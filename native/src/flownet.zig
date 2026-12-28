//! SIMD-accelerated OnlineFlowNet: wide-and-deep 2-layer residual MLP
//! (phi = [1, x, tanh(W1 x + b1)]) with heteroscedastic weighted Bayesian RLS,
//! prior-anchored Kalman forgetting, mini-batch replay Adam with multi-task
//! encoder gradients, drift-proportional hidden covariance inflation,
//! Kleinrock-power window headroom head, and calibrated logistic hazard head.
//!
//! Fixed dimensions (12 -> 8 hidden -> 21 phi) fit entirely in L1 cache and
//! match cbtorrent/neural.py OnlineFlowNet to floating-point precision.
const std = @import("std");

const alloc = std.heap.c_allocator;

pub const INPUT_DIM: usize = 12;
pub const HIDDEN_DIM: usize = 8;
pub const LINEAR_DIM: usize = 1 + INPUT_DIM; // bias + direct linear skip x
pub const PHI_DIM: usize = LINEAR_DIM + HIDDEN_DIM; // 21

pub const REPLAY_CAP: usize = 32;
pub const REPLAY_BATCH: usize = 8;
pub const REPLAY_STRIDE: u64 = 4;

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

inline fn dot21(a: *const [PHI_DIM]f64, b: *const [PHI_DIM]f64) f64 {
    const a0: Vec4 = a[0..4].*;
    const b0: Vec4 = b[0..4].*;
    const a1: Vec4 = a[4..8].*;
    const b1: Vec4 = b[4..8].*;
    const a2: Vec4 = a[8..12].*;
    const b2: Vec4 = b[8..12].*;
    const a3: Vec4 = a[12..16].*;
    const b3: Vec4 = b[12..16].*;
    const a4: Vec4 = a[16..20].*;
    const b4: Vec4 = b[16..20].*;
    const acc = a0 * b0 + a1 * b1 + a2 * b2 + a3 * b3 + a4 * b4;
    return @reduce(.Add, acc) + a[20] * b[20];
}

pub const FlowNet = struct {
    forgetting: f64,
    prior_cov: f64,
    noise_var: f64,
    lr: f64,
    weight_decay: f64,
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

    // Circular replay buffer for mini-batch encoder updates.
    replay_x: [REPLAY_CAP][INPUT_DIM]f64 = @splat(@splat(0.0)),
    replay_target: [REPLAY_CAP]f64 = @splat(0.0),
    replay_weight: [REPLAY_CAP]f64 = @splat(1.0),
    replay_head: usize = 0,
    replay_len: usize = 0,

    // Multi-task auxiliary encoder gradient accumulator (hazard + window heads).
    aux_gw1: [HIDDEN_DIM][INPUT_DIM]f64 = @splat(@splat(0.0)),
    aux_gb1: [HIDDEN_DIM]f64 = @splat(0.0),
    aux_count: u64 = 0,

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
        const inv_lam = 1.0 / prior_lambda;
        self.* = .{
            .forgetting = forgetting,
            .prior_cov = inv_lam,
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
        for (0..INPUT_DIM) |k| {
            phi_out[1 + k] = x[k];
        }
        for (0..HIDDEN_DIM) |j| {
            phi_out[LINEAR_DIM + j] = std.math.tanh(self.b1[j] + dot12(&self.w1[j], x));
        }
    }

    pub fn predictFast(self: *const FlowNet, x: *const [INPUT_DIM]f64, phi_out: *[PHI_DIM]f64) f64 {
        self.encode(x, phi_out);
        return clamp(dot21(&self.w_rate, phi_out), -1.5, 1.5);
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
            quad += phi_out[i] * dot21(&self.cov[i], phi_out);
        }
        sigma_out.* = @sqrt(@max(0.0, quad));
        return delta;
    }

    pub fn predictWindow(self: *const FlowNet, phi: *const [PHI_DIM]f64) f64 {
        return @exp(clamp(self.base_eta + dot21(&self.w_win, phi), 0.15, 1.6));
    }

    pub fn predictHazard(self: *const FlowNet, phi: *const [PHI_DIM]f64) f64 {
        const logit = clamp(self.hazard_bias + dot21(&self.w_hazard, phi), -6.0, 6.0);
        return 1.0 / (1.0 + @exp(-logit));
    }

    pub fn getLinearPriors(
        self: *const FlowNet,
        win_out: *[LINEAR_DIM]f64,
        hazard_out: *[LINEAR_DIM]f64,
    ) void {
        for (0..LINEAR_DIM) |i| {
            win_out[i] = self.w_win[i];
            hazard_out[i] = self.w_hazard[i];
        }
    }

    pub fn setLinearPriors(
        self: *FlowNet,
        win_in: ?*const [LINEAR_DIM]f64,
        hazard_in: ?*const [LINEAR_DIM]f64,
    ) void {
        if (win_in) |w| {
            for (0..LINEAR_DIM) |i| {
                if (std.math.isFinite(w[i])) {
                    self.w_win[i] = clamp(w[i], -0.4, 0.4);
                }
            }
        }
        if (hazard_in) |h| {
            for (0..LINEAR_DIM) |i| {
                if (std.math.isFinite(h[i])) {
                    self.w_hazard[i] = clamp(h[i], -0.4, 0.4);
                }
            }
        }
    }

    pub fn updateHazard(self: *FlowNet, phi: *const [PHI_DIM]f64, stalled: bool) f64 {
        const p = self.predictHazard(phi);
        const y: f64 = if (stalled) 1.0 else 0.0;
        // Unbiased logistic gradient keeps predicted hazard calibrated.
        const err = y - p;
        const lr: f64 = 0.12;
        for (0..PHI_DIM) |i| {
            const decay: f64 = if (i == 0) 1.0 else 0.992;
            self.w_hazard[i] = clamp(decay * self.w_hazard[i] + lr * err * phi[i], -2.5, 2.5);
        }
        // Accumulate multi-task encoder gradient (phi[1..13] = x, phi[13..21] = h).
        const g_logit = clamp(-err, -1.0, 1.0) * 0.25;
        for (0..HIDDEN_DIM) |j| {
            const hj = phi[LINEAR_DIM + j];
            const dz = g_logit * self.w_hazard[LINEAR_DIM + j] * (1.0 - hj * hj);
            self.aux_gb1[j] += dz;
            for (0..INPUT_DIM) |k| {
                self.aux_gw1[j][k] += dz * phi[1 + k];
            }
        }
        self.aux_count += 1;
        self.hazard_updates += 1;
        return p;
    }

    fn stepEncoder(self: *FlowNet) void {
        const n: usize = @min(self.replay_len, REPLAY_BATCH);
        if (n == 0) return;

        var gw1: [HIDDEN_DIM][INPUT_DIM]f64 = @splat(@splat(0.0));
        var gb1: [HIDDEN_DIM]f64 = @splat(0.0);
        var w_sum: f64 = 0.0;

        var phi_m: [PHI_DIM]f64 = undefined;
        for (0..n) |m| {
            const idx = (self.replay_head + REPLAY_CAP - 1 - m) % REPLAY_CAP;
            const xm = &self.replay_x[idx];
            const wm = self.replay_weight[idx];
            self.encode(xm, &phi_m);
            const pred_m = dot21(&self.w_rate, &phi_m);
            const g_out = clamp(pred_m - self.replay_target[idx], -1.0, 1.0) * wm;
            w_sum += wm;
            for (0..HIDDEN_DIM) |j| {
                const hj = phi_m[LINEAR_DIM + j];
                const dz = g_out * self.w_rate[LINEAR_DIM + j] * (1.0 - hj * hj);
                gb1[j] += dz;
                for (0..INPUT_DIM) |k| {
                    gw1[j][k] += dz * xm[k];
                }
            }
        }
        const inv_w = 1.0 / @max(w_sum, 1e-9);
        for (0..HIDDEN_DIM) |j| {
            gb1[j] *= inv_w;
            for (0..INPUT_DIM) |k| {
                gw1[j][k] *= inv_w;
            }
        }

        if (self.aux_count > 0) {
            const inv_aux = 1.0 / @as(f64, @floatFromInt(self.aux_count));
            for (0..HIDDEN_DIM) |j| {
                gb1[j] += self.aux_gb1[j] * inv_aux;
                self.aux_gb1[j] = 0.0;
                for (0..INPUT_DIM) |k| {
                    gw1[j][k] += self.aux_gw1[j][k] * inv_aux;
                    self.aux_gw1[j][k] = 0.0;
                }
            }
            self.aux_count = 0;
        }

        self.adam_step += 1;
        const b1: f64 = 0.9;
        const b2: f64 = 0.999;
        const step_f: f64 = @floatFromInt(self.adam_step);
        const bc1 = 1.0 - std.math.pow(f64, b1, step_f);
        const bc2 = 1.0 - std.math.pow(f64, b2, step_f);
        const step_lr = self.lr * @sqrt(bc2) / bc1;
        const wd = self.weight_decay;

        var sq_drift: f64 = 0.0;
        for (0..HIDDEN_DIM) |j| {
            const db = gb1[j];
            const mb = b1 * self.m_b1[j] + (1.0 - b1) * db;
            const vb = b2 * self.v_b1[j] + (1.0 - b2) * db * db;
            self.m_b1[j] = mb;
            self.v_b1[j] = vb;
            self.b1[j] = clamp(self.b1[j] - step_lr * mb / (@sqrt(vb) + 1e-8), -3.0, 3.0);

            for (0..INPUT_DIM) |k| {
                const wjk = self.w1[j][k];
                const grad = gw1[j][k] + wd * wjk;
                const mk = b1 * self.m_w1[j][k] + (1.0 - b1) * grad;
                const vk = b2 * self.v_w1[j][k] + (1.0 - b2) * grad * grad;
                self.m_w1[j][k] = mk;
                self.v_w1[j][k] = vk;
                const w_new = clamp(wjk - step_lr * mk / (@sqrt(vk) + 1e-8), -3.0, 3.0);
                const diff = w_new - wjk;
                sq_drift += diff * diff;
                self.w1[j][k] = w_new;
            }
        }

        // Inflate only the hidden-unit covariance diagonals proportionally to
        // encoder weight drift; the linear-skip block (0..LINEAR_DIM) never drifts.
        const rms_drift = @sqrt(sq_drift / @as(f64, @floatFromInt(HIDDEN_DIM * INPUT_DIM)));
        if (rms_drift > 0.0) {
            const inflate = @min(0.25 * self.prior_cov, 0.5 * rms_drift * self.prior_cov);
            for (LINEAR_DIM..PHI_DIM) |i| {
                self.cov[i][i] = @min(self.prior_cov, self.cov[i][i] + inflate);
            }
        }
    }

    pub fn updateRate(self: *FlowNet, x: *const [INPUT_DIM]f64, residual_target: f64, sample_weight: f64) f64 {
        const target = clamp(residual_target, -2.5, 2.5);
        const w = if (std.math.isFinite(sample_weight)) clamp(sample_weight, 0.25, 4.0) else 1.0;
        var phi: [PHI_DIM]f64 = undefined;
        self.encode(x, &phi);
        const pred = dot21(&self.w_rate, &phi);
        const err = target - pred;

        // 1. Prior-anchored stabilized Kalman forgetting + weighted Sherman-Morrison update.
        const forget_alpha = 1.0 - 0.25 * (1.0 - self.forgetting);
        if (forget_alpha < 1.0) {
            const prior_inject = (1.0 - forget_alpha) * self.prior_cov;
            const v_fa: Vec4 = @splat(forget_alpha);
            for (0..PHI_DIM) |i| {
                self.cov[i][0..4].* = @as(Vec4, self.cov[i][0..4].*) * v_fa;
                self.cov[i][4..8].* = @as(Vec4, self.cov[i][4..8].*) * v_fa;
                self.cov[i][8..12].* = @as(Vec4, self.cov[i][8..12].*) * v_fa;
                self.cov[i][12..16].* = @as(Vec4, self.cov[i][12..16].*) * v_fa;
                self.cov[i][16..20].* = @as(Vec4, self.cov[i][16..20].*) * v_fa;
                self.cov[i][20] *= forget_alpha;
                self.cov[i][i] += prior_inject;
            }
        }

        var p_phi: [PHI_DIM]f64 = undefined;
        for (0..PHI_DIM) |i| {
            p_phi[i] = dot21(&self.cov[i], &phi);
        }

        const eff_noise_var = self.noise_var / w;
        const denom = eff_noise_var + dot21(&phi, &p_phi);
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
        const pp4: Vec4 = p_phi[16..20].*;
        const pp20 = p_phi[20];
        for (0..PHI_DIM) |i| {
            const gi = gain[i];
            const v_gi: Vec4 = @splat(gi);
            self.cov[i][0..4].* = @as(Vec4, self.cov[i][0..4].*) - v_gi * pp0;
            self.cov[i][4..8].* = @as(Vec4, self.cov[i][4..8].*) - v_gi * pp1;
            self.cov[i][8..12].* = @as(Vec4, self.cov[i][8..12].*) - v_gi * pp2;
            self.cov[i][12..16].* = @as(Vec4, self.cov[i][12..16].*) - v_gi * pp3;
            self.cov[i][16..20].* = @as(Vec4, self.cov[i][16..20].*) - v_gi * pp4;
            self.cov[i][20] -= gi * pp20;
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

        // 2. Push into circular replay buffer; run mini-batch Adam every REPLAY_STRIDE updates.
        self.replay_x[self.replay_head] = x.*;
        self.replay_target[self.replay_head] = target;
        self.replay_weight[self.replay_head] = w;
        self.replay_head = (self.replay_head + 1) % REPLAY_CAP;
        if (self.replay_len < REPLAY_CAP) self.replay_len += 1;

        self.updates += 1;
        if (self.updates % REPLAY_STRIDE == 0) {
            self.stepEncoder();
        }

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
            const decay: f64 = if (i == 0) 1.0 else 0.995;
            self.w_win[i] = clamp(decay * self.w_win[i] + lr * signal * phi[i], -1.0, 1.0);
        }
        // Accumulate multi-task encoder gradient.
        const g_win = clamp(-signal, -1.0, 1.0) * 0.20;
        for (0..HIDDEN_DIM) |j| {
            const hj = phi[LINEAR_DIM + j];
            const dz = g_win * self.w_win[LINEAR_DIM + j] * (1.0 - hj * hj);
            self.aux_gb1[j] += dz;
            for (0..INPUT_DIM) |k| {
                self.aux_gw1[j][k] += dz * phi[1 + k];
            }
        }
        self.aux_count += 1;
        self.window_updates += 1;
        return 1;
    }
};

// ---------------------------------------------------------------- tests

const testing = std.testing;

test "FlowNet forward, weighted RLS/replay Adam, multi-task, priors and forgetting" {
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
    // Initial w_rate is 0, phi[0]=1 and phi[1..13]=x.
    try testing.expectApproxEqAbs(@as(f64, 0.0), d0, 1e-12);
    try testing.expectApproxEqAbs(@as(f64, 1.0), phi[0], 1e-12);
    for (0..INPUT_DIM) |k| {
        try testing.expectApproxEqAbs(x[k], phi[1 + k], 1e-12);
    }
    try testing.expect(sigma > 0.0);

    // Train toward +0.8 residual and verify convergence + symmetric positive covariance.
    var last_err: f64 = 10.0;
    for (0..25) |_| {
        last_err = net.updateRate(&x, 0.8, 1.5);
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

    // Hazard increases on stall events and accumulates multi-task gradient.
    const h0 = net.predictHazard(&phi);
    _ = net.updateHazard(&phi, true);
    try testing.expect(net.predictHazard(&phi) > h0);
    try testing.expect(net.aux_count > 0);

    // Linear prior round-trip and clamping.
    var win_p: [LINEAR_DIM]f64 = @splat(0.25);
    var haz_p: [LINEAR_DIM]f64 = @splat(-0.9); // should clamp to -0.4
    net.setLinearPriors(&win_p, &haz_p);
    var win_out: [LINEAR_DIM]f64 = undefined;
    var haz_out: [LINEAR_DIM]f64 = undefined;
    net.getLinearPriors(&win_out, &haz_out);
    try testing.expectApproxEqAbs(@as(f64, 0.25), win_out[0], 1e-12);
    try testing.expectApproxEqAbs(@as(f64, -0.4), haz_out[0], 1e-12);

    // After >100 updates, prior-anchored forgetting stays active on regime flip.
    for (0..100) |_| {
        _ = net.updateRate(&x, 0.8, 1.0);
    }
    for (0..25) |_| {
        _ = net.updateRate(&x, -0.8, 1.0);
    }
    const d2 = net.predictFast(&x, &phi);
    try testing.expect(d2 < -0.4);
    for (0..PHI_DIM) |i| {
        try testing.expect(net.cov[i][i] >= 1e-4);
        try testing.expect(net.cov[i][i] <= net.prior_cov + 1e-9);
    }
}
