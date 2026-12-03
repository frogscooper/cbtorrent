//! SIMD-accelerated OnlineFlowNet: 2-layer residual MLP with an online
//! Bayesian last layer (exponentially-forgotten Sherman-Morrison RLS),
//! Huber-clipped Adam encoder updates, Kleinrock-power window headroom head,
//! and online logistic stall/choke hazard head.
//!
//! Fixed dimensions (12 -> 16 -> 17) fit entirely in L1 cache and match
//! cbtorrent/neural.py OnlineFlowNet to floating-point precision.
const std = @import("std");

const alloc = std.heap.c_allocator;

pub const INPUT_DIM: usize = 12;
pub const HIDDEN_DIM: usize = 16;
pub const PHI_DIM: usize = HIDDEN_DIM + 1;

const Vec4 = @Vector(4, f64);

inline fn clamp(v: f64, lo: f64, hi: f64) f64 {
    return if (v < lo) lo else if (v > hi) hi else v;
}

inline fn dot12(a: *const [INPUT_DIM]f64, b: *const [INPUT_DIM]f64) f64 {
    const a0: Vec4 = a[0..4].*;
    const b0: Vec4 = b[0..4].*;
    const a1: Vec4 = a[4..8].*;
    const b1: Vec4 = b[4..8].*;
    const a2: Vec4 = a[8..12].*;
    const b2: Vec4 = b[8..12].*;
    const acc = a0 * b0 + a1 * b1 + a2 * b2;
    return @reduce(.Add, acc);
}

inline fn dot17(a: *const [PHI_DIM]f64, b: *const [PHI_DIM]f64) f64 {
    const a0: Vec4 = a[0..4].*;
    const b0: Vec4 = b[0..4].*;
    const a1: Vec4 = a[4..8].*;
    const b1: Vec4 = b[4..8].*;
    const a2: Vec4 = a[8..12].*;
    const b2: Vec4 = b[8..12].*;
    const a3: Vec4 = a[12..16].*;
    const b3: Vec4 = b[12..16].*;
    const acc = a0 * b0 + a1 * b1 + a2 * b2 + a3 * b3;
    return @reduce(.Add, acc) + a[16] * b[16];
}

pub const FlowNet = struct {
    forgetting: f64,
    noise_var: f64,
    lr: f64,
    weight_decay: f64,
    max_diag: f64 = 2.0,
    base_eta: f64 = 0.45,
    hazard_bias: f64 = -2.2,

    w1: [HIDDEN_DIM][INPUT_DIM]f64 = undefined,
    b1: [HIDDEN_DIM]f64 = @splat(0.0),
    m_w1: [HIDDEN_DIM][INPUT_DIM]f64 = @splat(@splat(0.0)),
    v_w1: [HIDDEN_DIM][INPUT_DIM]f64 = @splat(@splat(0.0)),
    m_b1: [HIDDEN_DIM]f64 = @splat(0.0),
    v_b1: [HIDDEN_DIM]f64 = @splat(0.0),
    adam_step: u64 = 0,

    w_rate: [PHI_DIM]f64 = @splat(0.0),
    cov: [PHI_DIM][PHI_DIM]f64 = @splat(@splat(0.0)),
    w_win: [PHI_DIM]f64 = @splat(0.0),
    w_hazard: [PHI_DIM]f64 = @splat(0.0),

    updates: u64 = 0,
    window_updates: u64 = 0,
    hazard_updates: u64 = 0,
    ema_abs_error: f64 = 0.0,

    pub fn create(
        w1_init: [*]const f64,
        prior_lambda: f64,
        noise_var: f64,
        forgetting: f64,
        lr: f64,
        weight_decay: f64,
    ) ?*FlowNet {
        const self = alloc.create(FlowNet) catch return null;
        self.* = .{
            .forgetting = forgetting,
            .noise_var = noise_var,
            .lr = lr,
            .weight_decay = weight_decay,
        };
        for (0..HIDDEN_DIM) |j| {
            const base = j * INPUT_DIM;
            for (0..INPUT_DIM) |k| {
                self.w1[j][k] = w1_init[base + k];
            }
        }
        const inv_lam = 1.0 / prior_lambda;
        for (0..PHI_DIM) |i| {
            self.cov[i][i] = inv_lam;
        }
        return self;
    }

    pub fn destroy(self: *FlowNet) void {
        alloc.destroy(self);
    }

    pub fn encode(self: *const FlowNet, x: *const [INPUT_DIM]f64, phi_out: *[PHI_DIM]f64) void {
        phi_out[0] = 1.0;
        for (0..HIDDEN_DIM) |j| {
            phi_out[j + 1] = std.math.tanh(self.b1[j] + dot12(&self.w1[j], x));
        }
    }

    pub fn predictFast(self: *const FlowNet, x: *const [INPUT_DIM]f64, phi_out: *[PHI_DIM]f64) f64 {
        self.encode(x, phi_out);
        return clamp(dot17(&self.w_rate, phi_out), -1.5, 1.5);
    }

    pub fn predictFull(
        self: *const FlowNet,
        x: *const [INPUT_DIM]f64,
        phi_out: *[PHI_DIM]f64,
        sigma_out: *f64,
    ) f64 {
        const delta = self.predictFast(x, phi_out);
        var quad: f64 = 0.0;
        for (0..PHI_DIM) |i| {
            quad += phi_out[i] * dot17(&self.cov[i], phi_out);
        }
        sigma_out.* = @sqrt(@max(0.0, quad));
        return delta;
    }

    pub fn predictWindow(self: *const FlowNet, phi: *const [PHI_DIM]f64) f64 {
        return @exp(clamp(self.base_eta + dot17(&self.w_win, phi), 0.15, 1.6));
    }

    pub fn predictHazard(self: *const FlowNet, phi: *const [PHI_DIM]f64) f64 {
        const logit = clamp(self.hazard_bias + dot17(&self.w_hazard, phi), -6.0, 6.0);
        return 1.0 / (1.0 + @exp(-logit));
    }

    pub fn updateHazard(self: *FlowNet, phi: *const [PHI_DIM]f64, stalled: bool) f64 {
        const p = self.predictHazard(phi);
        const y: f64 = if (stalled) 1.0 else 0.0;
        const err = (y - p) * (if (stalled) @as(f64, 2.5) else @as(f64, 1.0));
        const lr: f64 = 0.08;
        for (0..PHI_DIM) |i| {
            self.w_hazard[i] = clamp(0.992 * self.w_hazard[i] + lr * err * phi[i], -2.5, 2.5);
        }
        self.hazard_updates += 1;
        return p;
    }

    pub fn updateRate(self: *FlowNet, x: *const [INPUT_DIM]f64, residual_target: f64) f64 {
        const target = clamp(residual_target, -2.5, 2.5);
        var phi: [PHI_DIM]f64 = undefined;
        self.encode(x, &phi);
        const pred = dot17(&self.w_rate, &phi);
        const err = target - pred;

        // 1. Exponentially-forgotten Sherman-Morrison update on (w_rate, cov).
        var max_d: f64 = self.cov[0][0];
        for (1..PHI_DIM) |i| {
            if (self.cov[i][i] > max_d) max_d = self.cov[i][i];
        }
        if (max_d < self.max_diag) {
            const inv_gamma = 1.0 / self.forgetting;
            const v_ig: Vec4 = @splat(inv_gamma);
            for (0..PHI_DIM) |i| {
                self.cov[i][0..4].* = @as(Vec4, self.cov[i][0..4].*) * v_ig;
                self.cov[i][4..8].* = @as(Vec4, self.cov[i][4..8].*) * v_ig;
                self.cov[i][8..12].* = @as(Vec4, self.cov[i][8..12].*) * v_ig;
                self.cov[i][12..16].* = @as(Vec4, self.cov[i][12..16].*) * v_ig;
                self.cov[i][16] *= inv_gamma;
            }
        }

        var p_phi: [PHI_DIM]f64 = undefined;
        for (0..PHI_DIM) |i| {
            p_phi[i] = dot17(&self.cov[i], &phi);
        }

        const denom = self.noise_var + dot17(&phi, &p_phi);
        const inv_denom = 1.0 / @max(denom, 1e-9);
        var gain: [PHI_DIM]f64 = undefined;
        for (0..PHI_DIM) |i| {
            gain[i] = p_phi[i] * inv_denom;
            self.w_rate[i] = clamp(self.w_rate[i] + err * gain[i], -3.0, 3.0);
        }

        const pp0: Vec4 = p_phi[0..4].*;
        const pp1: Vec4 = p_phi[4..8].*;
        const pp2: Vec4 = p_phi[8..12].*;
        const pp3: Vec4 = p_phi[12..16].*;
        const pp16 = p_phi[16];
        for (0..PHI_DIM) |i| {
            const gi = gain[i];
            const v_gi: Vec4 = @splat(gi);
            self.cov[i][0..4].* = @as(Vec4, self.cov[i][0..4].*) - v_gi * pp0;
            self.cov[i][4..8].* = @as(Vec4, self.cov[i][4..8].*) - v_gi * pp1;
            self.cov[i][8..12].* = @as(Vec4, self.cov[i][8..12].*) - v_gi * pp2;
            self.cov[i][12..16].* = @as(Vec4, self.cov[i][12..16].*) - v_gi * pp3;
            self.cov[i][16] -= gi * pp16;
        }
        // Symmetrize and keep strictly positive diagonal.
        for (0..PHI_DIM) |i| {
            if (self.cov[i][i] < 1e-4) self.cov[i][i] = 1e-4;
            for (i + 1..PHI_DIM) |j| {
                const avg = 0.5 * (self.cov[i][j] + self.cov[j][i]);
                self.cov[i][j] = avg;
                self.cov[j][i] = avg;
            }
        }

        // 2. Backpropagate clipped residual error into hidden layer via Adam.
        self.adam_step += 1;
        const g_out = clamp(-err, -1.0, 1.0);
        const b1: f64 = 0.9;
        const b2: f64 = 0.999;
        const step_f: f64 = @floatFromInt(self.adam_step);
        const bc1 = 1.0 - std.math.pow(f64, b1, step_f);
        const bc2 = 1.0 - std.math.pow(f64, b2, step_f);
        const step_lr = self.lr * @sqrt(bc2) / bc1;
        const wd = self.weight_decay;

        for (0..HIDDEN_DIM) |j| {
            const hj = phi[j + 1];
            const dz = g_out * self.w_rate[j + 1] * (1.0 - hj * hj);
            const mb = b1 * self.m_b1[j] + (1.0 - b1) * dz;
            const vb = b2 * self.v_b1[j] + (1.0 - b2) * dz * dz;
            self.m_b1[j] = mb;
            self.v_b1[j] = vb;
            self.b1[j] = clamp(self.b1[j] - step_lr * mb / (@sqrt(vb) + 1e-8), -3.0, 3.0);

            for (0..INPUT_DIM) |k| {
                const wjk = self.w1[j][k];
                const grad = dz * x[k] + wd * wjk;
                const mk = b1 * self.m_w1[j][k] + (1.0 - b1) * grad;
                const vk = b2 * self.v_w1[j][k] + (1.0 - b2) * grad * grad;
                self.m_w1[j][k] = mk;
                self.v_w1[j][k] = vk;
                self.w1[j][k] = clamp(wjk - step_lr * mk / (@sqrt(vk) + 1e-8), -3.0, 3.0);
            }
        }

        self.updates += 1;
        const abs_err = @abs(err);
        self.ema_abs_error = if (self.updates == 1) abs_err else 0.85 * self.ema_abs_error + 0.15 * abs_err;
        return abs_err;
    }

    pub fn updateWindow(
        self: *FlowNet,
        phi: *const [PHI_DIM]f64,
        queue_inflation: f64,
        utilization: f64,
        rate_gain: f64,
    ) i32 {
        var signal: f64 = 0.0;
        if (queue_inflation > 0.45 and rate_gain <= 0.02) {
            signal = -@min(1.0, queue_inflation - 0.35);
        } else if (utilization >= 0.70 and queue_inflation < 0.25) {
            signal = 0.5;
        } else if (rate_gain > 0.08 and queue_inflation < 0.40) {
            signal = 0.25;
        }
        if (signal == 0.0) return 0;
        const lr: f64 = 0.04;
        for (0..PHI_DIM) |i| {
            self.w_win[i] = clamp(0.995 * self.w_win[i] + lr * signal * phi[i], -1.0, 1.0);
        }
        self.window_updates += 1;
        return 1;
    }
};

// ---------------------------------------------------------------- tests

const testing = std.testing;

test "FlowNet forward, RLS/Adam convergence, window and hazard updates" {
    var w1_init: [HIDDEN_DIM * INPUT_DIM]f64 = undefined;
    for (&w1_init, 0..) |*v, i| {
        v.* = @as(f64, @floatFromInt(@as(i32, @intCast(i % 7)) - 3)) * 0.1;
    }
    const net = FlowNet.create(&w1_init, 4.0, 0.25, 0.96, 0.015, 1e-3).?;
    defer net.destroy();

    const x: [INPUT_DIM]f64 = .{ 0.5, -0.2, 0.3, 0.1, 0.0, 0.4, -0.1, 0.2, 0.0, 0.0, 0.1, 0.0 };
    var phi: [PHI_DIM]f64 = undefined;
    var sigma: f64 = 0.0;
    const d0 = net.predictFull(&x, &phi, &sigma);
    // Initial w_rate is 0, so initial residual is 0 and sigma > 0.
    try testing.expectApproxEqAbs(@as(f64, 0.0), d0, 1e-12);
    try testing.expect(sigma > 0.0);

    // Train toward +0.8 residual and verify convergence + symmetric positive covariance.
    var last_err: f64 = 10.0;
    for (0..25) |_| {
        last_err = net.updateRate(&x, 0.8);
    }
    try testing.expect(last_err < 0.15);
    const d1 = net.predictFast(&x, &phi);
    try testing.expect(d1 > 0.6);
    for (0..PHI_DIM) |i| {
        try testing.expect(net.cov[i][i] >= 1e-4);
        for (i + 1..PHI_DIM) |j| {
            try testing.expectApproxEqAbs(net.cov[i][j], net.cov[j][i], 1e-12);
        }
    }

    // Window headroom expands when utilized with low inflation, contracts on bloat.
    const w0 = net.predictWindow(&phi);
    try testing.expectEqual(@as(i32, 1), net.updateWindow(&phi, 0.05, 0.9, 0.1));
    const w1 = net.predictWindow(&phi);
    try testing.expect(w1 > w0);
    for (0..5) |_| {
        _ = net.updateWindow(&phi, 0.9, 0.9, 0.0);
    }
    try testing.expect(net.predictWindow(&phi) < w1);

    // Hazard increases on stall events.
    const h0 = net.predictHazard(&phi);
    _ = net.updateHazard(&phi, true);
    try testing.expect(net.predictHazard(&phi) > h0);
}
