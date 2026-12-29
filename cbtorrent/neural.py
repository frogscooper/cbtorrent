"""Online physics-anchored residual neural control for BitTorrent peer scheduling.

FlowNet combines four principles without external dependencies or pretraining:

1. Block-level physics telemetry: separates propagation delay (min RTT) from
   bottleneck drain bandwidth via rolling inter-block windows, measuring both
   within the first few blocks of a stream.
2. Swarm-shared residual neural network (Neural-LinUCB): a compact 2-layer MLP
   with an online Bayesian last layer (exponentially-forgotten Sherman-Morrison
   RLS) and online Adam hidden updates. The residual head initializes at zero,
   anchoring early decisions to the exact physics prior and learning nonlinear
   swarm interactions only from SHA-1 verified pieces.
3. Kleinrock-power pipeline control: sizes each peer's request window from its
   bandwidth-delay product (BDP) with an online contextual headroom head that
   expands when window-starved and contracts when queuing delay inflates.
4. Weitzman Pandora's Box swarm exploration: prices the option value of evicting
   the slowest connected peer to probe unexplored addresses using the online
   empirical log-normal rate distribution, remaining download horizon, and
   observed live-peer probability.
"""
from collections import deque
from dataclasses import dataclass, field
import math
import random
from time import perf_counter

from . import native

BLOCK_SIZE = 16 * 1024
FEATURE_DIM = 12
HIDDEN_DIM = 8
LINEAR_DIM = 1 + FEATURE_DIM  # bias + direct linear skip x
PHI_DIM = LINEAR_DIM + HIDDEN_DIM  # 21: bias + x + hidden activations
REPLAY_CAP = 32
REPLAY_BATCH = 8
REPLAY_STRIDE = 4

try:  # Python >= 3.12: C-speed dot product for the tiny dense layers.
    from math import sumprod as _dot
except ImportError:  # pragma: no cover - 3.11 fallback
    def _dot(a, b):
        return sum(x * y for x, y in zip(a, b))


_log = math.log
_LOG_005 = _log(0.05)
_tanh = math.tanh
_exp = math.exp


def _clamp(value: float, lo: float, hi: float) -> float:
    return lo if value < lo else (hi if value > hi else value)


def _norm_cdf(z: float) -> float:
    return 0.5 * (1.0 + math.erf(z / math.sqrt(2.0)))


def _lognormal_call_option(mu: float, sigma: float, strike: float) -> float:
    """Exact E[max(0, R - strike)] for log(R) ~ Normal(mu, sigma^2)."""
    if strike <= 0.0:
        return math.exp(mu + 0.5 * sigma * sigma)
    if sigma <= 1e-6:
        return max(0.0, math.exp(mu) - strike)
    log_k = math.log(strike)
    d1 = (mu + sigma * sigma - log_k) / sigma
    d2 = (mu - log_k) / sigma
    return max(0.0, math.exp(mu + 0.5 * sigma * sigma) * _norm_cdf(d1) - strike * _norm_cdf(d2))


class OnlineFlowNet:
    """Compact pure-Python residual MLP with Bayesian last layer and window head.

    The rate head predicts a residual delta_log_rate relative to the physics
    prior, initialized identically to zero so early decisions never suffer from
    random-weight noise. Hidden weights train online with Huber-clipped Adam
    strictly on verified piece outcomes.
    """

    def __init__(self, *, input_dim=FEATURE_DIM, hidden_dim=HIDDEN_DIM, seed=2026,
                 prior_lambda=4.0, noise_var=0.25, forgetting=0.96, lr=0.015,
                 weight_decay=1e-3):
        self.input_dim = input_dim
        self.hidden_dim = hidden_dim
        self.linear_dim = 1 + input_dim
        self.phi_dim = self.linear_dim + hidden_dim
        self.forgetting = forgetting
        self.prior_cov = 1.0 / prior_lambda
        self.noise_var = noise_var
        self.lr = lr
        self.weight_decay = weight_decay

        rng = random.Random(seed)
        scale = math.sqrt(2.0 / (input_dim + hidden_dim))
        self.w1 = [[rng.gauss(0.0, scale) for _ in range(input_dim)] for _ in range(hidden_dim)]
        self.b1 = [0.0] * hidden_dim

        # Adam moments for hidden layer.
        self.m_w1 = [[0.0] * input_dim for _ in range(hidden_dim)]
        self.v_w1 = [[0.0] * input_dim for _ in range(hidden_dim)]
        self.m_b1 = [0.0] * hidden_dim
        self.v_b1 = [0.0] * hidden_dim
        self.adam_step = 0

        # Head 1: Bayesian Neural-Linear rate residual (w_rate = 0 initially).
        self.w_rate = [0.0] * self.phi_dim
        inv_lam = 1.0 / prior_lambda
        self.cov = [[inv_lam if i == j else 0.0 for j in range(self.phi_dim)]
                    for i in range(self.phi_dim)]

        # Head 2: Contextual pipeline headroom log-multiplier (w_win = 0 initially).
        self.w_win = [0.0] * self.phi_dim
        self.base_eta = 0.45  # exp(0.45) ~= 1.57x BDP base headroom

        # Head 3: Online calibrated logistic stall/choke hazard predictor (reuses phi).
        self.w_hazard = [0.0] * self.phi_dim
        self.hazard_bias = -2.2  # sigmoid(-2.2) ~= 0.10 prior hazard

        # Circular replay buffer for mini-batch Adam encoder updates.
        self.replay_x = [[0.0] * input_dim for _ in range(REPLAY_CAP)]
        self.replay_target = [0.0] * REPLAY_CAP
        self.replay_weight = [1.0] * REPLAY_CAP
        self.replay_head = 0
        self.replay_len = 0

        # Multi-task auxiliary encoder gradient accumulator (hazard + window heads).
        self.aux_gw1 = [[0.0] * input_dim for _ in range(hidden_dim)]
        self.aux_gb1 = [0.0] * hidden_dim
        self.aux_count = 0

        # Diagnostics.
        self.updates = 0
        self.window_updates = 0
        self.hazard_updates = 0
        self.ema_abs_error = 0.0
        self._native = None
        if native.active() and input_dim == FEATURE_DIM and hidden_dim == HIDDEN_DIM:
            w1_flat = [v for row in self.w1 for v in row]
            self._native = native.NativeFlowNet(
                w1_flat, prior_lambda, noise_var, forgetting, lr, weight_decay)

    def encode(self, x: list[float]) -> tuple[list[float], list[float]]:
        """Forward through wide-and-deep encoder; returns (phi=[1, x, h], h)."""
        if self._native is not None:
            return self._native.encode(x)
        h = [0.0] * self.hidden_dim
        for j in range(self.hidden_dim):
            h[j] = math.tanh(self.b1[j] + _dot(self.w1[j], x))
        phi = [1.0] + list(x) + h
        return phi, h

    def predict_rate_fast(self, x: list[float]) -> tuple[float, list[float]]:
        """Return (delta_log_rate, phi) without computing the covariance quadratic form."""
        if self._native is not None:
            return self._native.predict_rate_fast(x)
        phi, _ = self.encode(x)
        return _clamp(_dot(self.w_rate, phi), -1.5, 1.5), phi

    def predict_rate_residual(self, x: list[float]) -> tuple[float, float, list[float]]:
        """Return (delta_log_rate, epistemic_sigma, phi)."""
        if self._native is not None:
            return self._native.predict_rate_residual(x)
        delta, phi = self.predict_rate_fast(x)

        # Quadratic form phi^T P phi for epistemic uncertainty.
        quad = 0.0
        cov = self.cov
        for i in range(self.phi_dim):
            quad += phi[i] * _dot(cov[i], phi)
        sigma = math.sqrt(max(0.0, quad))
        return delta, sigma, phi

    def predict_window_multiplier(self, phi: list[float]) -> float:
        """Return multiplicative headroom over pure BDP."""
        if self._native is not None:
            return self._native.predict_window_multiplier(phi)
        return math.exp(_clamp(self.base_eta + _dot(self.w_win, phi), 0.15, 1.6))

    def predict_hazard(self, phi: list[float]) -> float:
        """Return predicted stall/choke/timeout hazard probability in (0, 1)."""
        if self._native is not None:
            return self._native.predict_hazard(phi)
        logit = _clamp(self.hazard_bias + _dot(self.w_hazard, phi), -6.0, 6.0)
        return 1.0 / (1.0 + math.exp(-logit))

    def get_linear_priors(self) -> tuple[list[float], list[float]]:
        """Return canonical bias+linear-skip weights of the window and hazard heads."""
        if self._native is not None:
            return self._native.get_linear_priors()
        return list(self.w_win[:self.linear_dim]), list(self.w_hazard[:self.linear_dim])

    def set_linear_priors(self, win_linear: list[float] | None = None,
                          hazard_linear: list[float] | None = None):
        """Seed bounded canonical bias+linear-skip weights for window/hazard heads."""
        if self._native is not None:
            self._native.set_linear_priors(win_linear, hazard_linear)
            return
        if win_linear is not None and len(win_linear) == self.linear_dim:
            for i, v in enumerate(win_linear):
                if math.isfinite(v):
                    self.w_win[i] = _clamp(float(v), -0.4, 0.4)
        if hazard_linear is not None and len(hazard_linear) == self.linear_dim:
            for i, v in enumerate(hazard_linear):
                if math.isfinite(v):
                    self.w_hazard[i] = _clamp(float(v), -0.4, 0.4)

    def update_hazard(self, phi: list[float], stalled: bool) -> float:
        """Online calibrated L2-regularized logistic SGD update for stall/choke hazard."""
        if self._native is not None:
            p = self._native.update_hazard(phi, stalled)
            self.hazard_updates += 1
            return p
        p = self.predict_hazard(phi)
        y = 1.0 if stalled else 0.0
        # Unbiased logistic gradient keeps predicted hazard calibrated.
        err = y - p
        lr = 0.12
        for i in range(self.phi_dim):
            decay = 1.0 if i == 0 else 0.992
            self.w_hazard[i] = _clamp(decay * self.w_hazard[i] + lr * err * phi[i], -2.5, 2.5)
        # Accumulate multi-task encoder gradient (phi[1..1+input_dim]=x, tail=h).
        g_logit = _clamp(-err, -1.0, 1.0) * 0.25
        lin = self.linear_dim
        for j in range(self.hidden_dim):
            hj = phi[lin + j]
            dz = g_logit * self.w_hazard[lin + j] * (1.0 - hj * hj)
            self.aux_gb1[j] += dz
            aux_row = self.aux_gw1[j]
            for k in range(self.input_dim):
                aux_row[k] += dz * phi[1 + k]
        self.aux_count += 1
        self.hazard_updates += 1
        return p

    def _step_encoder(self):
        """Mini-batch replay + multi-task Adam step on (W1, b1) with hidden drift inflation."""
        n = min(self.replay_len, REPLAY_BATCH)
        if n == 0:
            return
        lin = self.linear_dim
        gw1 = [[0.0] * self.input_dim for _ in range(self.hidden_dim)]
        gb1 = [0.0] * self.hidden_dim
        w_sum = 0.0

        for m in range(n):
            idx = (self.replay_head + REPLAY_CAP - 1 - m) % REPLAY_CAP
            xm = self.replay_x[idx]
            wm = self.replay_weight[idx]
            phi_m, _ = self.encode(xm)
            pred_m = _dot(self.w_rate, phi_m)
            g_out = _clamp(pred_m - self.replay_target[idx], -1.0, 1.0) * wm
            w_sum += wm
            for j in range(self.hidden_dim):
                hj = phi_m[lin + j]
                dz = g_out * self.w_rate[lin + j] * (1.0 - hj * hj)
                gb1[j] += dz
                g_row = gw1[j]
                for k in range(self.input_dim):
                    g_row[k] += dz * xm[k]

        inv_w = 1.0 / max(w_sum, 1e-9)
        for j in range(self.hidden_dim):
            gb1[j] *= inv_w
            g_row = gw1[j]
            for k in range(self.input_dim):
                g_row[k] *= inv_w

        if self.aux_count > 0:
            inv_aux = 1.0 / float(self.aux_count)
            for j in range(self.hidden_dim):
                gb1[j] += self.aux_gb1[j] * inv_aux
                self.aux_gb1[j] = 0.0
                g_row = gw1[j]
                aux_row = self.aux_gw1[j]
                for k in range(self.input_dim):
                    g_row[k] += aux_row[k] * inv_aux
                    aux_row[k] = 0.0
            self.aux_count = 0

        self.adam_step += 1
        b1, b2 = 0.9, 0.999
        bc1 = 1.0 - b1 ** self.adam_step
        bc2 = 1.0 - b2 ** self.adam_step
        step_lr = self.lr * math.sqrt(bc2) / bc1
        wd = self.weight_decay

        sq_drift = 0.0
        for j in range(self.hidden_dim):
            db = gb1[j]
            mb = b1 * self.m_b1[j] + (1.0 - b1) * db
            vb = b2 * self.v_b1[j] + (1.0 - b2) * db * db
            self.m_b1[j], self.v_b1[j] = mb, vb
            self.b1[j] = _clamp(self.b1[j] - step_lr * mb / (math.sqrt(vb) + 1e-8), -3.0, 3.0)

            w_row = self.w1[j]
            m_row = self.m_w1[j]
            v_row = self.v_w1[j]
            g_row = gw1[j]
            for k in range(self.input_dim):
                wjk = w_row[k]
                grad = g_row[k] + wd * wjk
                mk = b1 * m_row[k] + (1.0 - b1) * grad
                vk = b2 * v_row[k] + (1.0 - b2) * grad * grad
                m_row[k], v_row[k] = mk, vk
                w_new = _clamp(wjk - step_lr * mk / (math.sqrt(vk) + 1e-8), -3.0, 3.0)
                diff = w_new - wjk
                sq_drift += diff * diff
                w_row[k] = w_new

        # Inflate only hidden-unit covariance diagonals proportionally to encoder
        # drift; the linear-skip block (0..linear_dim) does not drift with W1.
        rms_drift = math.sqrt(sq_drift / float(self.hidden_dim * self.input_dim))
        if rms_drift > 0.0:
            inflate = min(0.25 * self.prior_cov, 0.5 * rms_drift * self.prior_cov)
            cov = self.cov
            for i in range(lin, self.phi_dim):
                cov[i][i] = min(self.prior_cov, cov[i][i] + inflate)

    def update_rate(self, x: list[float], residual_target: float,
                    sample_weight: float = 1.0) -> float:
        """Online heteroscedastic Bayesian RLS update + mini-batch replay Adam on encoder."""
        if self._native is not None:
            abs_err = self._native.update_rate(x, residual_target, sample_weight)
            self.updates += 1
            self.ema_abs_error = abs_err if self.updates == 1 else 0.85 * self.ema_abs_error + 0.15 * abs_err
            return abs_err
        target = _clamp(residual_target, -2.5, 2.5)
        w = _clamp(sample_weight, 0.25, 4.0) if math.isfinite(sample_weight) else 1.0
        phi, _ = self.encode(x)
        pred = _dot(self.w_rate, phi)
        err = target - pred

        # 1. Prior-anchored stabilized Kalman forgetting + weighted Sherman-Morrison update.
        cov = self.cov
        forget_alpha = 1.0 - 0.25 * (1.0 - self.forgetting)
        if forget_alpha < 1.0:
            prior_inject = (1.0 - forget_alpha) * self.prior_cov
            for i in range(self.phi_dim):
                row = cov[i]
                for j in range(self.phi_dim):
                    row[j] *= forget_alpha
                row[i] += prior_inject

        p_phi = [_dot(cov[i], phi) for i in range(self.phi_dim)]

        eff_noise_var = self.noise_var / w
        denom = eff_noise_var + _dot(phi, p_phi)
        inv_denom = 1.0 / max(denom, 1e-9)
        gain = [v * inv_denom for v in p_phi]

        for i in range(self.phi_dim):
            self.w_rate[i] = _clamp(self.w_rate[i] + err * gain[i], -3.0, 3.0)

        for i in range(self.phi_dim):
            gi = gain[i]
            row = cov[i]
            for j in range(self.phi_dim):
                row[j] -= gi * p_phi[j]
        # Symmetrize and keep strictly positive diagonal.
        for i in range(self.phi_dim):
            if cov[i][i] < 1e-4:
                cov[i][i] = 1e-4
            for j in range(i + 1, self.phi_dim):
                avg = 0.5 * (cov[i][j] + cov[j][i])
                cov[i][j] = cov[j][i] = avg

        # 2. Push into circular replay buffer; step encoder every REPLAY_STRIDE updates.
        self.replay_x[self.replay_head] = list(x)
        self.replay_target[self.replay_head] = target
        self.replay_weight[self.replay_head] = w
        self.replay_head = (self.replay_head + 1) % REPLAY_CAP
        if self.replay_len < REPLAY_CAP:
            self.replay_len += 1

        self.updates += 1
        if self.updates % REPLAY_STRIDE == 0:
            self._step_encoder()

        abs_err = abs(err)
        self.ema_abs_error = abs_err if self.updates == 1 else 0.85 * self.ema_abs_error + 0.15 * abs_err
        return abs_err

    def update_window(self, phi: list[float], queue_inflation: float,
                      utilization: float, rate_gain: float):
        """Online Kleinrock-power gradient for pipeline headroom + multi-task encoder signal."""
        if self._native is not None:
            if self._native.update_window(phi, queue_inflation, utilization, rate_gain):
                self.window_updates += 1
            return
        signal = 0.0
        if queue_inflation > 0.45 and rate_gain <= 0.02:
            # Queuing delay grew without throughput gain: drain bufferbloat.
            signal = -min(1.0, queue_inflation - 0.35)
        elif utilization >= 0.70 and queue_inflation < 0.25:
            # Window-saturated with flat queuing: probe slightly more headroom.
            signal = 0.5
        elif rate_gain > 0.08 and queue_inflation < 0.40:
            signal = 0.25
        if signal == 0.0:
            return
        lr = 0.04
        for i in range(self.phi_dim):
            decay = 1.0 if i == 0 else 0.995
            self.w_win[i] = _clamp(decay * self.w_win[i] + lr * signal * phi[i], -1.0, 1.0)
        g_win = _clamp(-signal, -1.0, 1.0) * 0.20
        lin = self.linear_dim
        for j in range(self.hidden_dim):
            hj = phi[lin + j]
            dz = g_win * self.w_win[lin + j] * (1.0 - hj * hj)
            self.aux_gb1[j] += dz
            aux_row = self.aux_gw1[j]
            for k in range(self.input_dim):
                aux_row[k] += dz * phi[1 + k]
        self.aux_count += 1
        self.window_updates += 1


class DiscoveryBandit:
    """O(1) Beta-Binomial UCB bandit over discovery source and IP family.

    Learns which candidate sources (tracker, PEX, DHT, explicit) and address
    families (IPv4 vs IPv6) connect and unchoke reliably in the current swarm,
    with negligible CPU and memory overhead (at most 8 buckets).
    """

    def __init__(self):
        # bucket (source, is_ipv6) -> [successes, attempts]
        self.buckets: dict[tuple[str, bool], list[float]] = {}
        self.total_attempts = 0

    def _key(self, address, source: str) -> tuple[str, bool]:
        host = address[0] if isinstance(address, tuple) and address else ""
        return (source or "unknown", ":" in str(host))

    def record(self, address, source: str, succeeded: bool):
        key = self._key(address, source)
        stats = self.buckets.get(key)
        if stats is None:
            stats = [1.0, 2.0]  # Beta(1, 1) neutral prior
            self.buckets[key] = stats
        if succeeded:
            stats[0] += 1.0
        stats[1] += 1.0
        self.total_attempts += 1

    def score(self, address, source: str, referrer_bonus: float = 0.0) -> float:
        key = self._key(address, source)
        stats = self.buckets.get(key)
        if stats is None:
            # Prefer explicitly supplied, live PEX, and tracker peers ahead of cold DHT entries.
            prior = {"explicit": 0.80, "pex": 0.72, "tracker": 0.68}.get(source, 0.42)
            return prior + 0.25 + referrer_bonus
        mean = stats[0] / stats[1]
        bonus = 0.22 * math.sqrt(math.log(max(2, self.total_attempts + 2)) / stats[1])
        return mean + bonus + referrer_bonus


@dataclass
class PeerTelemetry:
    """Physical link measurements for one peer, updated from blocks and verified pieces."""
    min_rtt: float | None = None
    ewma_rtt: float | None = None
    drain_rate: float | None = None       # RTT-deconvolved inter-block rate
    short_rate: float | None = None       # fast block-window rate
    verified_rate: float | None = None    # EWMA of SHA-1 verified piece rates
    abandoned_rate: float | None = None   # ephemeral rate from early probe cut
    verified_samples: int = 0
    blocks_seen: int = 0
    jitter: float = 0.0
    ewma_dt: float | None = None
    last_active_at: float = 0.0
    last_inflight: int = 0
    last_window: int = 8
    failures: int = 0
    change_streak: int = 0
    change_dir: int = 0
    # Rolling arrival window (timestamp, size) within the current stream.
    arrivals: deque = field(default_factory=lambda: deque(maxlen=16))
    arrivals_bytes: int = 0
    stream_started: float = 0.0
    stream_bytes: int = 0
    # Cached pre-outcome neural features for causal verified training.
    pending_x: list[float] | None = None
    pending_phi: list[float] | None = None
    pending_log_prior: float | None = None
    last_verified_rate: float | None = None
    # Cached pipeline window to avoid hot-loop neural forward passes on every block.
    cached_window: int | None = None
    cached_window_blocks: int = -1
    # Cached context-free fast prediction: (key, now, (rate, phi)).
    _pred_cache: tuple | None = None
    # Queue-free window probe for high-BDP links (0 = not probing).
    probe_window: int = 0
    remote_reqq: int | None = None
    _last_rate_update: float = 0.0
    # Real request-table signals from the Zig data plane (native path only).
    pending_depth: int = 0
    snubbed: int = 0
    oldest_pending: float = 0.0
    choke_events: int = 0
    max_pending: int = 0
    # Verified piece accumulator to average out overlapping out-of-order completions.
    accum_verified_bytes: int = 0
    accum_verified_seconds: float = 0.0
    # Window-averaged in-flight depth / utilization across a verified window.
    accum_inflight_sum: float = 0.0
    accum_util_sum: float = 0.0
    accum_util_samples: int = 0
    # Cached peer piece availability fraction from last SchedulingContext.
    avail_frac: float = 1.0
    # Rolling per-epoch unexplained queuing delay (epoch_seq, excess_s) for RFC 8382 SBD.
    queue_history: deque = field(default_factory=lambda: deque(maxlen=10))
    isolated_congestion: bool = False

    def start_stream(self, now: float):
        self.arrivals.clear()
        self.arrivals_bytes = 0
        self.stream_started = now
        self.stream_bytes = 0
        self.cached_window = None
        self._pred_cache = None
        self.probe_window = 0
        self._last_rate_update = 0.0
        self.accum_verified_bytes = 0
        self.accum_verified_seconds = 0.0
        self.accum_inflight_sum = 0.0
        self.accum_util_sum = 0.0
        self.accum_util_samples = 0
        self.pending_depth = 0
        self.snubbed = 0
        self.oldest_pending = 0.0
        self.choke_events = 0
        self.max_pending = 0
        self.queue_history.clear()
        self.isolated_congestion = False

    def _record_rtt(self, rtt: float):
        if self.min_rtt is None:
            self.min_rtt = rtt
            self.ewma_rtt = rtt
        else:
            # Track propagation floor with very slow relaxation for route changes.
            if rtt < self.min_rtt:
                self.min_rtt = rtt
            else:
                self.min_rtt += 0.002 * (rtt - self.min_rtt)
            self.ewma_rtt = 0.75 * self.ewma_rtt + 0.25 * rtt

    def record_block(self, size: int, rtt: float | None, inflight: int, now: float,
                     *, blocks: int = 1):
        self.blocks_seen += blocks
        self.stream_bytes += size
        self.last_inflight = inflight
        self.pending_depth = inflight
        self.last_active_at = now
        self.accum_inflight_sum += inflight * blocks
        self.accum_util_sum += min(1.0, inflight / max(1, self.last_window)) * blocks
        self.accum_util_samples += blocks

        if rtt is not None and math.isfinite(rtt) and rtt > 0.0:
            self._record_rtt(rtt)

        if self.arrivals:
            prev_t, _ = self.arrivals[-1]
            dt = now - prev_t
            if dt > 1e-5:
                if self.ewma_dt is None:
                    self.ewma_dt = dt
                else:
                    ratio = abs(math.log(max(dt, 1e-5) / max(self.ewma_dt, 1e-5)))
                    self.jitter = 0.8 * self.jitter + 0.2 * min(ratio, 3.0)
                    self.ewma_dt = 0.75 * self.ewma_dt + 0.25 * dt

        if len(self.arrivals) == self.arrivals.maxlen:
            self.arrivals_bytes -= self.arrivals[0][1]
        self.arrivals.append((now, size))
        self.arrivals_bytes += size

        # Exact RTT-cancelling drain rate over rolling window of >= 2 blocks:
        # bytes[1..k] / (t_k - t_0) cancels the first block's propagation delay.
        # After the first 4 blocks, update log-space EWMAs every 4 blocks or >= 15 ms
        # to eliminate hot-loop math.log/exp overhead without losing rate tracking.
        if (len(self.arrivals) >= 2
                and (blocks > 1 or self.blocks_seen <= 4 or (self.blocks_seen & 3) == 0
                     or now - self._last_rate_update >= 0.015)):
            t0, b0 = self.arrivals[0]
            span = now - t0
            if span >= 0.002:
                self._last_rate_update = now
                window_bytes = self.arrivals_bytes - b0
                raw = min(2000 * 1024 * 1024, window_bytes / span)
                if self.drain_rate is None:
                    self.drain_rate = raw
                else:
                    # Smooth in log-space for multiplicative stability.
                    alpha = 0.35 if inflight >= 1 else 0.15
                    self.drain_rate = math.exp((1.0 - alpha) * math.log(self.drain_rate) + alpha * math.log(raw))
                if self.short_rate is None:
                    self.short_rate = raw
                else:
                    self.short_rate = math.exp(0.55 * math.log(self.short_rate) + 0.45 * math.log(raw))

    def record_batch(self, stats, now: float):
        """Absorb one Zig drain aggregate directly from LinkStats.

        Zig's LinkState already updates the rolling arrival window, RTT EWMAs,
        drain/short rate EWMAs, and jitter per block, so Python copies those
        exact estimators in O(1) instead of recomputing log/exp per drain.
        """
        blocks = int(stats.blocks)
        if blocks:
            self.blocks_seen += blocks
            self.stream_bytes += int(stats.bytes)
            inflight = int(stats.pending)
            self.last_inflight = inflight
            self.last_active_at = now
            self.accum_inflight_sum += inflight * blocks
            self.accum_util_sum += min(1.0, inflight / max(1, self.last_window)) * blocks
            self.accum_util_samples += blocks
            min_rtt = float(stats.min_rtt)
            if math.isfinite(min_rtt) and min_rtt > 0.0:
                self.min_rtt = min_rtt
            ewma_rtt = float(stats.ewma_rtt)
            if math.isfinite(ewma_rtt) and ewma_rtt > 0.0:
                self.ewma_rtt = ewma_rtt
            drain_rate = float(stats.drain_rate)
            if math.isfinite(drain_rate) and drain_rate > 0.0:
                self.drain_rate = drain_rate
            short_rate = float(stats.short_rate)
            if math.isfinite(short_rate) and short_rate > 0.0:
                self.short_rate = short_rate
            jitter = float(stats.jitter)
            if math.isfinite(jitter) and jitter >= 0.0:
                self.jitter = jitter
        self.pending_depth = int(stats.pending)
        self.snubbed = int(stats.snubbed)
        self.oldest_pending = max(0.0, float(stats.oldest_ms)) / 1000.0
        self.choke_events = int(stats.choke_events)
        if int(stats.max_pending) > self.max_pending:
            self.max_pending = int(stats.max_pending)
        if self.snubbed > 0:
            self.cached_window = None

    def record_verified(self, size: int, seconds: float, now: float) -> float:
        rate = max(1.0, size / max(seconds, 1e-5))
        self.last_active_at = now
        self.abandoned_rate = None
        if self.verified_rate is None:
            self.verified_rate = rate
            self.change_streak = 0
            self.change_dir = 0
        else:
            # CUSUM-style regime-shift reset after 2 consistent >2x deviations.
            direction = 1 if rate > 2.0 * self.verified_rate else (-1 if rate < 0.5 * self.verified_rate else 0)
            if direction != 0 and direction == self.change_dir:
                self.change_streak += 1
                if self.change_streak >= 2:
                    self.verified_rate = rate
                    self.drain_rate = rate
                    self.short_rate = rate
                    self.change_streak = 0
                    self.change_dir = 0
                else:
                    self.verified_rate = math.exp(0.5 * math.log(self.verified_rate) + 0.5 * math.log(rate))
            else:
                self.change_dir = direction
                self.change_streak = 1 if direction != 0 else 0
                alpha = 0.45
                self.verified_rate = math.exp((1.0 - alpha) * math.log(self.verified_rate) + alpha * math.log(rate))
        self.verified_samples += 1
        if self.verified_samples <= 2 or self.change_dir != 0:
            self.cached_window = None
        return rate

    def record_abandon(self, delivered_bytes: int, elapsed: float, now: float, *, stalled: bool = False):
        self.last_active_at = now
        self.cached_window = None
        if stalled:
            # Penalize a peer that went silent so healthy peers take over immediately.
            stall_rate = max(1.0, max(delivered_bytes, BLOCK_SIZE) / max(elapsed, 1.0))
            if self.verified_rate is not None:
                self.verified_rate = min(self.verified_rate * 0.25, stall_rate)
            self.short_rate = stall_rate
            self.abandoned_rate = stall_rate
            return
        if self.drain_rate is not None and len(self.arrivals) >= 2:
            est = self.drain_rate
        elif delivered_bytes > 0 and elapsed > 0:
            est = delivered_bytes / elapsed
        else:
            return
        self.abandoned_rate = max(1.0, est)
        if self.short_rate is None:
            self.short_rate = self.abandoned_rate
        else:
            self.short_rate = min(self.short_rate, self.abandoned_rate)

    def prior_rate(self, now: float | None = None) -> float | None:
        """Best physics-based rate estimate before neural residual correction."""
        if self.verified_rate is not None:
            if self.short_rate is not None and len(self.arrivals) >= 3:
                # If a live stream is actively collapsing or surging, react before piece end.
                ratio = self.short_rate / max(self.verified_rate, 1.0)
                if ratio < 0.5 or ratio > 2.0:
                    return math.exp(0.4 * math.log(self.verified_rate) + 0.6 * math.log(self.short_rate))
                return math.exp(0.7 * math.log(self.verified_rate) + 0.3 * math.log(self.short_rate))
            return self.verified_rate
        if self.drain_rate is not None:
            return self.drain_rate
        if self.abandoned_rate is not None:
            return self.abandoned_rate
        return None


class NeuralPolicy:
    """FlowNet online neural transfer policy with BDP windowing and Pandora's Box exploration."""

    stream = True
    abandon_min_elapsed = 0.25
    abandon_interval = 0.20

    def __init__(self, *, start_slots=12, max_slots=48, epoch_seconds=1.0, min_gain=0.05,
                 initial_window=16, max_window=120, exploration_beta=0.35,
                 pandora_margin=1.5, priors=None, seed=2026, clock=None):
        if not 1 <= start_slots <= max_slots <= 128:
            raise ValueError("require 1 <= start_slots <= max_slots <= 128")
        if not math.isfinite(epoch_seconds) or epoch_seconds <= 0:
            raise ValueError("epoch_seconds must be positive and finite")
        if not 0 <= min_gain < 1:
            raise ValueError("min_gain must be in [0, 1)")
        if not 1 <= initial_window <= max_window <= 128:
            raise ValueError("require 1 <= initial_window <= max_window <= 128")
        if not math.isfinite(exploration_beta) or exploration_beta < 0:
            raise ValueError("exploration_beta must be finite and nonnegative")
        if not math.isfinite(pandora_margin) or pandora_margin <= 0:
            raise ValueError("pandora_margin must be finite and positive")

        self.clock = clock or perf_counter
        self.start_slots = start_slots
        self.max_slots = max_slots
        self.epoch_seconds = epoch_seconds
        self.min_gain = min_gain
        self.initial_window = initial_window
        self.max_window = max_window
        self.exploration_beta = exploration_beta
        self.pandora_margin = pandora_margin
        self.priors = priors

        self.net = OnlineFlowNet(seed=seed)
        self.discovery = DiscoveryBandit()
        self.connect_times: deque = deque(maxlen=32)
        self.peers: dict = {}

        # Instantaneous smoothed aggregate goodput (available within ~50 ms, not 2 s).
        self.goodput_window: deque = deque()  # (timestamp, bytes)
        self.goodput_bytes = 0
        self.recent_goodput: float | None = None

        # Concurrency & shared-bottleneck / bufferbloat controller state.
        self.slots = start_slots
        self.accepted = start_slots
        self.reference: float | None = None
        self.trial = False
        self.cooldown = 0
        self.epoch_start: float | None = None
        self.epoch_bytes = 0
        self.history: list[tuple[int, int]] = []
        self._last_context_unexplored = 0
        self._last_max_connections = max_slots
        self._last_remaining_bytes = 0
        self._last_total_pieces = 0
        self._last_active_ratio = 0.5
        self._last_rem_frac = 0.5
        self.congestion_scale = 1.0
        self.bufferbloat_events = 0
        self._epoch_seq = 0
        self.sbd_correlation: float | None = None
        self.isolated_congestion_peers = 0
        self._active_peers_snapshot: tuple = ()

        # Swarm statistics for Pandora's Box option pricing.
        self.live_peers_seen: set = set()
        self.dead_peers_seen: set = set()
        self.evicted_peers: set = set()
        self._stats_dirty = True
        self._stats_at = 0.0
        self._cached_stats = (math.log(256 * 1024), 1.0, 0)

        # Diagnostics.
        self.deferrals = 0
        self.stops = 0
        self.rotations = 0
        self.abandons = 0
        self.evictions = 0
        self.active_evictions = 0
        self.explorer_cuts = 0
        self.tail_stalls = 0
        self.predictive_races = 0
        self.locality_hits = 0
        self.mid_splits = 0
        self._last_active_evict = 0.0

        # Apply opt-in non-identifying local network priors if provided.
        if self.priors is not None:
            loaded = self.priors.load()
            cp90 = loaded.get("connect_p90_s")
            if cp90 is not None:
                for _ in range(3):
                    self.connect_times.append(cp90)
            saved_slots = loaded.get("accepted_slots")
            if saved_slots is not None:
                self.slots = self.accepted = max(1, min(self.max_slots, saved_slots))
            for key, pair in loaded.get("source_yield", {}).items():
                self.discovery.buckets[key] = list(pair)
                self.discovery.total_attempts += int(pair[1])
            win_lin = loaded.get("win_linear")
            haz_lin = loaded.get("hazard_linear")
            if win_lin is not None or haz_lin is not None:
                self.net.set_linear_priors(win_lin, haz_lin)

    # Internal helpers --------------------------------------------------------------

    def _state(self, peer) -> PeerTelemetry:
        st = self.peers.get(peer)
        if st is None:
            st = PeerTelemetry()
            self.peers[peer] = st
        return st

    def _swarm_log_stats(self) -> tuple[float, float, int]:
        """Normal-Inverse-Gamma posterior predictive (mu, sigma_pred, count) of log-rates.

        Using an Empirical Bayes prior over swarm heterogeneity prevents premature
        variance collapse if the first few sampled peers happen to have similar
        slow speeds while unexplored faster peers remain in the swarm.
        """
        now = self.clock()
        if not self._stats_dirty or (self._stats_at > 0.0 and now - self._stats_at < 0.25):
            return self._cached_stats
        logs = []
        for st in self.peers.values():
            r = st.prior_rate()
            if r is not None and r > 0:
                logs.append(math.log(r))
        n = len(logs)
        if n == 0:
            res = (math.log(256 * 1024), 1.0, 0)
        else:
            mu = sum(logs) / n
            sse = sum((v - mu) ** 2 for v in logs) if n > 1 else 0.0
            nu0 = 4.0
            sigma0_sq = 0.85 * 0.85
            post_var = (nu0 * sigma0_sq + sse) / (nu0 + n)
            pred_sigma = math.sqrt(post_var * (1.0 + 1.0 / (nu0 + n)))
            res = (mu, pred_sigma, n)
        self._cached_stats = res
        self._stats_dirty = False
        self._stats_at = now
        return res

    def _p_live(self) -> float:
        live = len(self.live_peers_seen)
        dead = len(self.dead_peers_seen)
        return (live + 2.0) / (live + dead + 2.0)

    def _median_min_rtt(self) -> float:
        rtts = sorted(st.min_rtt for st in self.peers.values() if st.min_rtt is not None)
        if not rtts:
            return 0.05
        return rtts[len(rtts) // 2]

    def _instant_goodput(self, now: float) -> float | None:
        # Maintain a ~1.0 s sliding window for responsive goodput estimation.
        cutoff = now - 1.0
        while self.goodput_window and self.goodput_window[0][0] < cutoff:
            _, old = self.goodput_window.popleft()
            self.goodput_bytes -= old
        if len(self.goodput_window) >= 2:
            span = now - self.goodput_window[0][0]
            if span >= 0.04 and self.goodput_bytes > 0:
                return self.goodput_bytes / span
        return self.recent_goodput

    def update_context_scalars(self, peer, active_count: int, unclaimed_count: int,
                               total_pieces: int, avail_count: int | None = None):
        """O(1) scalar context refresh for hot paths that skip building SchedulingContext."""
        self._last_active_ratio = _clamp(active_count / max(1, self.max_slots), 0.0, 1.0)
        if total_pieces > 0:
            self._last_total_pieces = total_pieces
            self._last_rem_frac = _clamp(unclaimed_count / total_pieces, 0.0, 1.0)
            if avail_count is not None and peer in self.peers:
                self.peers[peer].avail_frac = _clamp(avail_count / total_pieces, 0.0, 1.0)

    def _remember_context(self, context, peer=None):
        """Cache lightweight scalar context signals so context-free calls match inference."""
        if context is None:
            return
        self._last_context_unexplored = context.unexplored_count
        self._last_max_connections = context.max_connections
        self._last_remaining_bytes = self._remaining_bytes(context)
        self._active_peers_snapshot = tuple(context.active)
        self._last_active_ratio = _clamp(len(context.active) / max(1, self.max_slots), 0.0, 1.0)
        if context.total_pieces > 0:
            self._last_total_pieces = context.total_pieces
            self._last_rem_frac = _clamp(context.unclaimed_count / context.total_pieces, 0.0, 1.0)
            if peer is not None and peer in context.avail_counts:
                self._state(peer).avail_frac = _clamp(
                    context.avail_counts[peer] / context.total_pieces, 0.0, 1.0)

    def _features(self, peer, now: float, context=None, *,
                  allow_fallback: bool = False) -> tuple[list[float], float] | None:
        """Build dimensionless 12-D feature vector and log_prior for peer."""
        st = self.peers.get(peer)
        if st is None:
            return None
        mu_log, _, _ = self._swarm_log_stats()
        prior = st.prior_rate(now)
        if prior is None or prior <= 0:
            if not allow_fallback:
                return None
            prior = math.exp(mu_log)

        log_prior = _log(prior)
        short_r = st.short_rate or prior
        ver_r = st.verified_rate or prior
        min_rtt = st.min_rtt if st.min_rtt is not None else self._median_min_rtt()
        ewma_rtt = st.ewma_rtt if st.ewma_rtt is not None else min_rtt
        bdp_blocks = prior * min_rtt / BLOCK_SIZE
        if bdp_blocks < 1.0:
            bdp_blocks = 1.0

        avail_frac = st.avail_frac
        active_ratio = self._last_active_ratio
        rem_frac = self._last_rem_frac
        if context is not None:
            total = context.total_pieces
            if total > 0:
                self._last_total_pieces = total
                rf = context.unclaimed_count / total
                rem_frac = 0.0 if rf < 0.0 else (1.0 if rf > 1.0 else rf)
                self._last_rem_frac = rem_frac
                ac = context.avail_counts.get(peer)
                if ac is not None:
                    af = ac / total
                    avail_frac = 0.0 if af < 0.0 else (1.0 if af > 1.0 else af)
                    st.avail_frac = avail_frac
            ms = self.max_slots
            ar = len(context.active) / (ms if ms > 1 else 1)
            active_ratio = 0.0 if ar < 0.0 else (1.0 if ar > 1.0 else ar)
            self._last_active_ratio = active_ratio

        last_active = st.last_active_at
        staleness = (now - last_active) if (last_active > 0.0 and now > last_active) else 0.0
        infl = st.last_inflight - 1
        if infl < 0:
            infl = 0
        denom_r = prior if prior > 32768.0 else 32768.0
        expected_rtt = min_rtt + (infl * BLOCK_SIZE) / denom_r
        floor_p = ewma_rtt if ewma_rtt > expected_rtt else expected_rtt
        if floor_p < 0.05:
            floor_p = 0.05
        pending_excess = (st.oldest_pending - floor_p) if st.oldest_pending > floor_p else 0.0
        pd_depth = st.pending_depth if st.pending_depth > 1 else 1
        snub_frac = st.snubbed / pd_depth
        if snub_frac < 0.0:
            snub_frac = 0.0
        elif snub_frac > 1.0:
            snub_frac = 1.0

        log_short = _log(short_r if short_r > 1.0 else 1.0)
        log_ver = _log(ver_r if ver_r > 1.0 else 1.0)
        log_min_rtt = _log(min_rtt if min_rtt > 1e-4 else 1e-4)
        log_ewma_rtt = _log(ewma_rtt if ewma_rtt > 1e-4 else 1e-4)
        win_v = st.last_window if st.last_window > 1.0 else 1.0
        age_v = staleness if staleness > pending_excess else pending_excess
        x = [
            _tanh(0.5 * (log_short - mu_log)),
            _tanh(0.5 * (log_ver - mu_log)),
            _tanh(log_short - log_ver),
            _tanh(0.5 * (log_min_rtt - _LOG_005)),
            _tanh(log_ewma_rtt - log_min_rtt),
            _tanh(0.5 * _log(win_v / bdp_blocks)),
            _tanh(st.jitter),
            2.0 * avail_frac - 1.0,
            _tanh(0.5 * st.failures + 2.0 * snub_frac + 0.35 * st.choke_events),
            _tanh(0.5 * _log(1.0 + age_v)),
            2.0 * active_ratio - 1.0,
            2.0 * rem_frac - 1.0,
        ]
        return x, log_prior

    def predict_peer_fast(self, peer, now: float | None = None, context=None) -> tuple[float, list[float]] | None:
        """Predict (rate_bytes_per_sec, phi) without computing epistemic covariance."""
        now = self.clock() if now is None else now
        if context is None:
            st = self.peers.get(peer)
            if st is None:
                return None
            key = (
                st.blocks_seen, st.verified_samples, st.failures,
                st.snubbed, st.choke_events, self.net.updates,
                st.last_window, st.avail_frac,
            )
            cached = st._pred_cache
            if cached is not None and cached[0] == key and 0.0 <= now - cached[1] < 0.05:
                return cached[2]
            built = self._features(peer, now, None)
            if built is None:
                return None
            x, log_prior = built
            delta, phi = self.net.predict_rate_fast(x)
            result = (_exp(log_prior + delta), phi)
            st._pred_cache = (key, now, result)
            return result
        built = self._features(peer, now, context)
        if built is None:
            return None
        x, log_prior = built
        delta, phi = self.net.predict_rate_fast(x)
        return _exp(log_prior + delta), phi

    def predict_peer(self, peer, now: float | None = None, context=None) -> tuple[float, float, list[float]] | None:
        """Predict (rate_bytes_per_sec, log_uncertainty_sigma, phi) for a known peer."""
        now = self.clock() if now is None else now
        built = self._features(peer, now, context)
        if built is None:
            return None
        x, log_prior = built
        delta, sigma, phi = self.net.predict_rate_residual(x)
        # Add mild Kalman process-noise drift for stale peers so recovered peers get reconsidered.
        st = self.peers[peer]
        staleness = max(0.0, now - st.last_active_at) if st.last_active_at > 0 else 0.0
        sigma_total = math.sqrt(sigma * sigma + 0.02 * min(staleness, 30.0))
        rate = math.exp(log_prior + delta)
        return rate, sigma_total, phi

    def _remaining_bytes(self, context) -> int:
        in_flight = sum(max(0, a.size - a.received) for a in context.active.values())
        return context.unclaimed_count * context.piece_size + in_flight

    def _pandora_value(self, victim_rate: float, context, unexplored: int,
                       waste_bytes: float = 0.0) -> bool:
        """Weitzman Pandora's Box option test: is replacing victim with an unexplored peer +EV?"""
        if unexplored <= 0:
            return False
        now = context.now if context.now > 0 else self.clock()
        goodput = self._instant_goodput(now)
        if not goodput or goodput <= 0:
            # Early in download before goodput stabilizes: explore if many pieces remain.
            return context.unclaimed_count > max(4, 2 * context.concurrency)
        rem_bytes = self._remaining_bytes(context)
        horizon = rem_bytes / goodput
        probe_time = max(0.30, 2.0 * self._median_min_rtt())
        if horizon <= 1.8 * probe_time:
            return False
        mu, sigma, count = self._swarm_log_stats()
        if count < 2:
            return context.unclaimed_count > context.concurrency
        upside_rate = _lognormal_call_option(mu, sigma, victim_rate)
        p_live = self._p_live()
        expected_gain = p_live * upside_rate * max(0.0, horizon - probe_time)
        probe_cost = victim_rate * probe_time + waste_bytes + 0.5 * BLOCK_SIZE
        return expected_gain > self.pandora_margin * probe_cost

    def _explorer_reserve(self) -> int:
        """Reserve 1-2 connection slots for pre-dialing while unexplored peers have positive EV."""
        if self._last_context_unexplored <= 0 or self._last_max_connections <= 4:
            return 0
        # If we have measured peers and even the bottom active tier looks unimprovable, drop reserve.
        known_rates = sorted(r for st in self.peers.values() if (r := st.prior_rate()) is not None)
        if len(known_rates) >= 4:
            now = self.clock()
            goodput = self._instant_goodput(now)
            if goodput and goodput > 0 and self._last_remaining_bytes > 0:
                horizon = self._last_remaining_bytes / goodput
                probe_time = max(0.30, 2.0 * self._median_min_rtt())
                if horizon <= 2.0 * probe_time:
                    return 0
        return 2 if self._last_max_connections >= 8 and self._last_context_unexplored >= 2 else 1

    # Learning & telemetry hooks ----------------------------------------------------

    def stream_started(self, peer, context=None):
        now = self.clock()
        st = self._state(peer)
        st.start_stream(now)
        self.live_peers_seen.add(peer)
        self.evicted_peers.discard(peer)
        self._remember_context(context, peer)
        built = self._features(peer, now, context)
        if built is not None:
            x, log_prior = built
            _, phi = self.net.predict_rate_fast(x)
            st.pending_x, st.pending_phi, st.pending_log_prior = x, phi, log_prior
        else:
            # First stream of an unseen peer: snapshot causal features for hazard
            # tracking so first-piece stalls/completions train w_hazard, while
            # keeping pending_x None so w_rate never trains on a swarm-mean guess.
            fb = self._features(peer, now, context, allow_fallback=True)
            if fb is not None:
                _, phi = self.net.predict_rate_fast(fb[0])
                st.pending_x, st.pending_phi, st.pending_log_prior = None, phi, None

    def record_telemetry(self, peer, piece_index, size, rtt, inflight, now, piece_size=0):
        st = self._state(peer)
        if st.stream_started == 0.0:
            st.start_stream(now)
        self.live_peers_seen.add(peer)
        prev_drain = st.drain_rate
        st.record_block(size, rtt, inflight, now)
        if st.drain_rate is not prev_drain:
            self._stats_dirty = True

    def record_telemetry_stats(self, peer, stats, now):
        """Absorb one native drain aggregate (real request-table + link data)."""
        st = self._state(peer)
        if st.stream_started == 0.0:
            st.start_stream(now)
        self.live_peers_seen.add(peer)
        prev_drain = st.drain_rate
        st.record_batch(stats, now)
        if st.drain_rate is not prev_drain:
            self._stats_dirty = True

    def record_bytes(self, size):
        now = self.clock()
        if size > 0:
            self.goodput_window.append((now, size))
            self.goodput_bytes += size
            # Keep sliding window bounded.
            cutoff = now - 1.0
            while self.goodput_window and self.goodput_window[0][0] < cutoff:
                _, old = self.goodput_window.popleft()
                self.goodput_bytes -= old
        if self.epoch_start is None:
            self.epoch_start = now
        self.epoch_bytes += size
        self._maybe_end_epoch(now)

    def _check_shared_bottleneck(self, goodput: float) -> bool:
        """Detect shared local-link bufferbloat via RFC 8382 cross-peer delay correlation.

        Subtracts each peer's expected healthy pipelining serialization time
        (inflight * BLOCK_SIZE / rate) so full BDP pipelines never false-trigger.
        Separates synchronized local ISP queuing (throttles globally) from
        uncorrelated remote seeder congestion (damps/isolates only those peers).
        """
        self._epoch_seq += 1
        seq = self._epoch_seq
        checked = bloated = 0
        excesses = []
        candidates = self._active_peers_snapshot or tuple(self.peers)
        peer_metrics: list[tuple[object, PeerTelemetry, float, bool]] = []
        for peer in candidates:
            st = self.peers.get(peer)
            if st is None or st.min_rtt is None or st.ewma_rtt is None or st.blocks_seen < 4:
                continue
            rate = max(st.drain_rate or 0.0, st.short_rate or 0.0)
            if rate <= 0.0:
                continue
            checked += 1
            expected_rtt = st.min_rtt + (max(0, st.last_inflight - 1) * BLOCK_SIZE) / max(rate, 32768.0)
            excess = max(0.0, st.ewma_rtt - expected_rtt)
            is_bloated = excess > 0.080 and st.ewma_rtt / max(expected_rtt, 0.01) > 1.50
            if is_bloated:
                bloated += 1
                excesses.append(excess)
            st.queue_history.append((seq, excess))
            peer_metrics.append((peer, st, excess, is_bloated))

        # RFC 8382-inspired O(P*M) cross-peer queuing synchronization index:
        # for K standardized peer queuing series z_i(t), the exact mean pairwise
        # Pearson correlation is r_bar = (K * Var(mean_z) - 1) / (K - 1).
        r_bar: float | None = None
        peer_corr: dict = {}
        group_recent_q = 0.0
        group_mean_q = 0.0
        min_common = 4
        window_epochs = tuple(range(max(1, seq - 7), seq + 1))
        if len(window_epochs) >= min_common and len(peer_metrics) >= 3:
            aligned_raw: list[tuple[object, PeerTelemetry, list[float]]] = []
            epoch_maps = []
            for peer, st, _, _ in peer_metrics:
                emap = dict(st.queue_history)
                if seq in emap:
                    epoch_maps.append((peer, st, emap))
            common_epochs = [
                e for e in window_epochs
                if sum(1 for _, _, emap in epoch_maps if e in emap) >= 3
            ]
            if len(common_epochs) >= min_common:
                m = len(common_epochs)
                for peer, st, emap in epoch_maps:
                    if all(e in emap for e in common_epochs):
                        aligned_raw.append((peer, st, [emap[e] for e in common_epochs]))
                z_series: list[tuple[object, PeerTelemetry, list[float], float, float]] = []
                for peer, st, vals in aligned_raw:
                    mu = sum(vals) / m
                    var = sum((v - mu) ** 2 for v in vals) / m
                    std = math.sqrt(var)
                    if std >= 0.004:  # >= 4 ms variation needed for meaningful correlation
                        z_series.append((peer, st, [(v - mu) / std for v in vals], mu, vals[-1]))
                k = len(z_series)
                if k >= 3:
                    z_bar = [sum(entry[2][t] for entry in z_series) / k for t in range(m)]
                    var_z_bar = sum(v * v for v in z_bar) / m
                    r_bar = _clamp((k * var_z_bar - 1.0) / (k - 1), -1.0, 1.0)
                    group_mean_q = sum(entry[3] for entry in z_series) / k
                    group_recent_q = sum(entry[4] for entry in z_series) / k
                    for peer, _, zs, _, _ in z_series:
                        z_other = [(k * z_bar[t] - zs[t]) / (k - 1) for t in range(m)]
                        var_other = sum(v * v for v in z_other) / m
                        if var_other > 1e-12:
                            cov = sum(zs[t] * z_other[t] for t in range(m)) / m
                            peer_corr[peer] = _clamp(cov / math.sqrt(var_other), -1.0, 1.0)
        self.sbd_correlation = r_bar

        frac = bloated / checked if checked > 0 else 0.0
        # Path A: Synchronized moderate-or-high queuing across >=3 peers (RFC 8382).
        correlated_bloat = (
            r_bar is not None
            and r_bar >= 0.55
            and group_recent_q > 0.020
            and group_recent_q >= 0.90 * group_mean_q
            and (self.reference is None or goodput <= self.reference * 1.01)
        )
        # Path B: Sustained pinned saturation fallback (flat queues or early epochs),
        # suppressed when multi-epoch correlation proves congestion is independent.
        uncorrelated_remote = r_bar is not None and r_bar < 0.20
        saturated_bloat = (
            checked >= 4
            and frac >= 0.70
            and not uncorrelated_remote
            and (self.reference is None or goodput <= self.reference * 0.98)
        )

        if correlated_bloat or saturated_bloat:
            self.bufferbloat_events += 1
            excesses.sort()
            med_excess = excesses[len(excesses) // 2] if excesses else group_recent_q
            # Severe home-router queueing (>200 ms excess) backs off harder and
            # reaches a 0.35 floor so DNS/browsing stay responsive.
            factor = 0.65 if med_excess > 0.200 else 0.80
            self.congestion_scale = max(0.35, self.congestion_scale * factor)
            # Invalidate window caches and drop upward probes so queues drain promptly.
            for peer, st, _, _ in peer_metrics:
                st.isolated_congestion = False
                st.cached_window = None
                st.probe_window = 0
            self.isolated_congestion_peers = 0
            return True

        # Not a shared local bottleneck: isolate individually congested remote peers
        # so only their pipelines back off while healthy peers stay at full speed.
        iso_count = 0
        for peer, st, _, is_bloated in peer_metrics:
            r_i = peer_corr.get(peer)
            isolated_now = is_bloated and ((r_i is not None and r_i < 0.25) or frac < 0.50 or uncorrelated_remote)
            if isolated_now != st.isolated_congestion:
                st.isolated_congestion = isolated_now
                st.cached_window = None
            if st.isolated_congestion:
                iso_count += 1
        self.isolated_congestion_peers = iso_count

        if self.congestion_scale < 1.0 and frac < 0.30 and (r_bar is None or r_bar < 0.45):
            # Recover faster once shared queueing clears (r_bar < 0.35), while
            # staying cautious (+0.05) when correlation is still borderline.
            step = 0.10 if (r_bar is None or r_bar < 0.35) else 0.05
            self.congestion_scale = min(1.0, self.congestion_scale + step)
        return False

    def _maybe_end_epoch(self, now):
        if self.epoch_start is None or now - self.epoch_start < self.epoch_seconds:
            return
        goodput = self.epoch_bytes / (now - self.epoch_start)
        self.recent_goodput = goodput
        self.history.append((self.slots, round(goodput)))
        if len(self.history) > 64:
            del self.history[0]
        self.epoch_start, self.epoch_bytes = now, 0
        congested = self._check_shared_bottleneck(goodput)
        if self.trial:
            if not congested and self.reference is not None and goodput > self.reference * (1.0 + self.min_gain):
                self.accepted, self.reference = self.slots, goodput
            else:
                self.slots, self.cooldown = self.accepted, 2
            self.trial = False
        elif self.reference is None or self.slots == self.accepted:
            self.reference = goodput if self.reference is None else max(
                goodput, 0.5 * self.reference + 0.5 * goodput)
        if congested:
            # Local link is genuinely bufferbloated: pause expansion and trim
            # concurrent streams down toward a router-friendly floor (4).
            floor_slots = min(self.accepted, max(4, self.start_slots // 3))
            if self.slots > floor_slots and (self.reference is None or goodput <= self.reference * 0.98):
                trim = max(2, self.slots // 4)
                self.slots = max(floor_slots, self.slots - trim)
                self.accepted = min(self.accepted, self.slots)
            self.cooldown = max(self.cooldown, 3)
        elif self.cooldown:
            self.cooldown -= 1
        elif not self.trial and self.slots < self.max_slots:
            step = max(2, self.slots // 2)
            self.slots = min(self.max_slots, self.slots + step)
            self.trial = True

    def finish(self):
        """Persist opt-in privacy-safe aggregate local link priors on completion."""
        if self.priors is None:
            return
        cp90 = None
        if len(self.connect_times) >= 3:
            ordered = sorted(self.connect_times)
            cp90 = ordered[min(len(ordered) - 1, int(0.9 * len(ordered)))]
        win_lin, haz_lin = self.net.get_linear_priors()
        self.priors.save(
            connect_p90_s=cp90,
            accepted_slots=self.accepted if self.history else None,
            source_yield=self.discovery.buckets if self.discovery.total_attempts >= 4 else None,
            win_linear=win_lin if self.net.window_updates >= 4 else None,
            hazard_linear=haz_lin if self.net.hazard_updates >= 4 else None,
        )

    def observe(self, peer, size, seconds):
        """Train both per-peer telemetry and shared FlowNet strictly on verified pieces.

        Consecutive fast overlapping pieces are accumulated to at least 0.15 s
        (after the peer's first verified piece) so out-of-order cross-piece block
        arrivals do not inject artificial 1-2 ms inter-completion spikes into the
        residual network.
        """
        if size <= 0 or not math.isfinite(seconds) or seconds <= 0:
            raise ValueError("training requires positive bytes and finite positive time")
        now = self.clock()
        st = self._state(peer)
        self.live_peers_seen.add(peer)
        st.accum_verified_bytes += size
        st.accum_verified_seconds += seconds
        if st.verified_samples > 0 and st.accum_verified_seconds < 0.15:
            st.last_active_at = now
            return

        win_bytes = st.accum_verified_bytes
        win_seconds = st.accum_verified_seconds
        st.accum_verified_bytes = 0
        st.accum_verified_seconds = 0.0
        util_samples = st.accum_util_samples
        avg_inflight = (st.accum_inflight_sum / util_samples) if util_samples > 0 else float(st.last_inflight)
        avg_util = (st.accum_util_sum / util_samples) if util_samples > 0 else (st.last_inflight / max(1, st.last_window))
        st.accum_inflight_sum = 0.0
        st.accum_util_sum = 0.0
        st.accum_util_samples = 0

        # Train FlowNet using the causal pre-window features before mutating verified_rate.
        actual_rate = max(1.0, win_bytes / win_seconds)
        prev_verified = st.last_verified_rate
        if st.pending_phi is not None:
            self.net.update_hazard(st.pending_phi, stalled=False)
        if st.pending_x is not None and st.pending_log_prior is not None:
            residual_target = math.log(actual_rate) - st.pending_log_prior
            dur_w = _clamp(win_seconds / 0.5, 0.25, 4.0)
            jitter_pen = 1.0 / (1.0 + 0.5 * st.jitter)
            sample_weight = _clamp(dur_w * jitter_pen, 0.25, 4.0)
            self.net.update_rate(st.pending_x, residual_target, sample_weight)
            if st.pending_phi is not None and st.min_rtt is not None and st.ewma_rtt is not None:
                rate_est = max(st.drain_rate or 0.0, st.short_rate or 0.0, actual_rate, 32768.0)
                expected_rtt = st.min_rtt + (max(0.0, avg_inflight - 1.0) * BLOCK_SIZE) / rate_est
                q_infl = max(0.0, math.log(max(st.ewma_rtt, 1e-4) / max(expected_rtt, 1e-4)))
                r_gain = (actual_rate - prev_verified) / max(prev_verified, 1.0) if prev_verified else 0.0
                self.net.update_window(st.pending_phi, q_infl, avg_util, r_gain)

        st.record_verified(win_bytes, win_seconds, now)
        st.last_verified_rate = actual_rate
        self._stats_dirty = True

        # Refresh cached causal features for the next verified window in this stream.
        built = self._features(peer, now)
        if built is not None:
            x, log_prior = built
            _, phi = self.net.predict_rate_fast(x)
            st.pending_x, st.pending_phi, st.pending_log_prior = x, phi, log_prior

    def observe_connect(self, peer, seconds: float, source: str = "unknown"):
        """Record a successful TCP connect latency and discovery-source hit."""
        if math.isfinite(seconds) and seconds > 0.0:
            self.connect_times.append(seconds)
        self.discovery.record(peer, source, succeeded=True)

    def observe_abandon(self, peer, delivered_bytes, elapsed, *, stalled: bool = False):
        """Record ephemeral slow-probe observation; train hazard head only on true stalls."""
        now = self.clock()
        st = self._state(peer)
        if stalled:
            self.tail_stalls += 1
            if st.pending_phi is not None:
                self.net.update_hazard(st.pending_phi, stalled=True)
        st.record_abandon(delivered_bytes, elapsed, now, stalled=stalled)
        st.pending_x = st.pending_phi = st.pending_log_prior = None
        self._stats_dirty = True

    def observe_failure(self, peer, phase, permanent=False, source: str = "unknown"):
        st = self._state(peer)
        st.failures += 1
        if phase in ("piece", "wait", "unchoke") and st.pending_phi is not None:
            self.net.update_hazard(st.pending_phi, stalled=True)
        st.pending_x = st.pending_phi = st.pending_log_prior = None
        if phase in ("connect", "handshake", "unchoke") and peer not in self.live_peers_seen:
            self.dead_peers_seen.add(peer)
            self.discovery.record(peer, source, succeeded=False)
        if permanent:
            # Discard ephemeral state from banned/corrupt peers.
            self.peers.pop(peer, None)
            self._stats_dirty = True

    # Adaptive dial & timeout controls ----------------------------------------------

    def connect_timeout(self, base_timeout: float) -> float:
        """Short adaptive TCP connect timeout so dead SYNs clear ~5x faster."""
        if len(self.connect_times) < 3:
            return min(base_timeout, 2.5)
        ordered = sorted(self.connect_times)
        p90 = ordered[min(len(ordered) - 1, int(0.9 * len(ordered)))]
        return min(base_timeout, max(1.8, min(5.0, 4.0 * p90 + 0.6)))

    def unchoke_timeout(self, base_timeout: float) -> float:
        """Bound how long a choking peer can occupy a connection slot before unchoking."""
        limit = 8.0 if len(self.live_peers_seen) >= 2 else 12.0
        return min(base_timeout, limit)

    def dial_concurrency(self, max_connections: int) -> int:
        """Router-safe half-open dial concurrency (prevents home NAT exhaustion)."""
        if self.congestion_scale < 0.85:
            return max(1, min(max_connections, 2))
        if len(self.live_peers_seen) < 8:
            target = 10
        else:
            p_live = self._p_live()
            target = 6 if p_live < 0.65 else 4
        return max(1, min(max_connections, target))

    def rank_dial_candidates(self, candidates, sources: dict, referrers: dict | None = None):
        """Order uncontacted peers by DiscoveryBandit UCB score (precomputes <=8 bucket scores)."""
        if len(candidates) <= 1:
            return list(candidates)
        referrers = referrers or {}
        mu_log, _, _ = self._swarm_log_stats()
        bucket_scores: dict[tuple[str, bool], float] = {}
        ref_bonuses: dict = {}

        def key(addr):
            src = sources.get(addr, "unknown")
            bkey = (src, ":" in addr[0])
            base = bucket_scores.get(bkey)
            if base is None:
                base = self.discovery.score(addr, src, 0.0)
                bucket_scores[bkey] = base
            ref = referrers.get(addr)
            if ref is None:
                return base
            bonus = ref_bonuses.get(ref)
            if bonus is None:
                bonus = 0.0
                if ref in self.peers:
                    ref_rate = self.peers[ref].prior_rate()
                    if ref_rate is not None and ref_rate > 0:
                        bonus = 0.08 * math.tanh(0.5 * (math.log(ref_rate) - mu_log))
                ref_bonuses[ref] = bonus
            return base + bonus

        return sorted(candidates, key=key, reverse=True)

    # Control decisions -------------------------------------------------------------

    def target_concurrency(self) -> int:
        self._maybe_end_epoch(self.clock())
        reserve = self._explorer_reserve()
        cap = max(1, self._last_max_connections - reserve)
        return max(1, min(self.slots, cap))

    def set_peer_reqq(self, peer, reqq: int | None):
        """Record a peer's BEP 10 advertised request queue limit (reqq)."""
        if reqq is None or reqq <= 0:
            return
        st = self._state(peer)
        clamped = max(1, min(256, int(reqq)))
        if st.remote_reqq != clamped:
            st.remote_reqq = clamped
            st.cached_window = None

    def pipeline_for(self, peer) -> int:
        st = self.peers.get(peer)
        if st is None:
            return self.initial_window
        cap = max(1, min(st.remote_reqq, 256)) if st.remote_reqq is not None else self.max_window
        if st.cached_window is not None and st.blocks_seen - st.cached_window_blocks < max(16, st.cached_window):
            return min(cap, st.cached_window)
        pred = self.predict_peer_fast(peer)
        if pred is None:
            return min(cap, self.initial_window)
        rate, phi = pred
        min_rtt = st.min_rtt
        if min_rtt is None:
            # Before first RTT sample arrives, stay conservative to avoid hoarding.
            win = max(1, min(cap, self.initial_window))
        else:
            # Include a 4 ms scheduling/batching floor for healthy peers so fast
            # low-RTT links (LAN/loopback/NVMe) keep enough blocks in flight to
            # amortize syscalls without hoarding on slow or snubbed peers.
            eff_rtt = max(min_rtt, 0.004) if st.snubbed == 0 else min_rtt
            bdp = rate * eff_rtt / BLOCK_SIZE
            iso_scale = 0.80 if st.isolated_congestion else 1.0
            mult = self.net.predict_window_multiplier(phi) * self.congestion_scale * iso_scale
            eff_cap = cap if self.congestion_scale >= 0.95 else max(2, int(cap * self.congestion_scale))
            win = max(1 if eff_cap == 1 else 2, min(eff_cap, math.ceil(bdp * mult) + 1))
            # At a full window the measured rate is window/RTT, so the BDP
            # estimate is self-consistent at any window and cannot discover
            # spare capacity on its own. When the window is already many blocks
            # and the RTT sits at its floor (no queue), probe upward; a rate-
            # limited peer shows queueing delay and keeps the conservative win.
            # Never probe upward while the shared local link or peer is congested.
            if (self.congestion_scale >= 0.95 and st.verified_samples > 0
                    and st.snubbed == 0 and not st.isolated_congestion and bdp >= 8.0):
                floor_rtt = st.min_rtt
                queued = (st.ewma_rtt is not None
                          and st.ewma_rtt > floor_rtt * 1.5 + 0.01)
                prev = st.probe_window or st.last_window or win
                if queued:
                    # Queue delay: back off gently instead of collapsing to the
                    # self-consistent estimate (which would lose the ramp).
                    st.probe_window = max(win, prev * 3 // 4)
                elif st.last_inflight == 0 or st.last_inflight >= max(1, int(prev * 0.65)):
                    # Only double the probe window when the peer is actually
                    # filling the current window (avoid burst spikes when
                    # application-limited on a home link).
                    st.probe_window = min(eff_cap, max(win, prev * 2))
                else:
                    st.probe_window = max(win, prev)
                win = max(win, st.probe_window)
            elif st.snubbed or st.isolated_congestion or self.congestion_scale < 0.95:
                st.probe_window = 0
        st.last_window = win
        st.cached_window = win
        st.cached_window_blocks = st.blocks_seen
        return win

    def max_pieces_for(self, peer, context) -> int:
        """Dynamic in-flight piece cap: up to 16 for fast high-BDP peers, 1 for slow/tail."""
        self._remember_context(context, peer)
        st = self.peers.get(peer)
        if st is None or (st.verified_samples == 0 and st.blocks_seen < 3):
            # Unproven peer: hold at most 1 piece until its speed is measured.
            return 1
        if context.unclaimed_count <= max(2, context.concurrency):
            return 1
        pred = self.predict_peer_fast(peer, context.now, context)
        if pred is None:
            return 1
        rate, _ = pred
        now = context.now if context.now > 0 else self.clock()
        goodput = self._instant_goodput(now)
        if goodput and goodput > 0:
            rem_time = self._remaining_bytes(context) / goodput
            if context.piece_size / max(rate, 1.0) > 0.45 * rem_time:
                return 1
        win = self.pipeline_for(peer)
        blocks_per_piece = max(1, math.ceil(context.piece_size / BLOCK_SIZE))
        if win < blocks_per_piece:
            # A window that cannot fill one piece never benefits from a second.
            return 1
        needed = math.ceil(win / blocks_per_piece) + 1
        # The native request table has 32 per-connection slots; half of the
        # policy's slot budget keeps piece claims bounded even at max window.
        cap = min(16, max(1, self.max_slots // 2))
        return max(1, min(cap, needed))

    def _prefer_abundant(self, peer) -> bool:
        st = self.peers.get(peer)
        if st is None or st.verified_samples == 0:
            return True
        if st.pending_phi is not None and self.net.predict_hazard(st.pending_phi) > 0.25:
            return True
        return False

    def prefer_abundant_fast(self, peer) -> bool:
        """prefer_abundant() without a context: only this peer's measured state matters."""
        return self._prefer_abundant(peer)

    def prefer_abundant(self, peer, context) -> bool:
        """Assign abundant pieces to unproven or high-hazard peers; rarest-first to proven peers."""
        return self._prefer_abundant(peer)

    def _prefer_contiguous(self, peer) -> bool:
        st = self.peers.get(peer)
        if st is None or st.isolated_congestion:
            return False
        if st.verified_samples == 0 and st.blocks_seen < 4:
            return False
        return not self._prefer_abundant(peer)

    def prefer_contiguous_fast(self, peer) -> bool:
        """prefer_contiguous() without a context: true for proven healthy peers."""
        return self._prefer_contiguous(peer)

    def prefer_contiguous(self, peer, context=None) -> bool:
        """Keep proven peers on contiguous piece runs within the selected rarity bucket."""
        return self._prefer_contiguous(peer)

    def record_locality_hit(self):
        self.locality_hits += 1

    def stall_timeout(self, peer, context, idle) -> float | None:
        """Return a tight tail silence deadline when healthy peers can take over a stalled piece.

        Returns None during normal transfer so the receive path pays zero overhead.
        """
        if context.unclaimed_count > max(2, context.concurrency):
            return None
        # Only arm tail silence watchdog if at least one other peer can finish the work.
        now = context.now if context.now > 0 else self.clock()
        has_other = bool(idle) or any(
            other != peer and (act.last_progress == 0.0 or now - act.last_progress <= 1.0)
            for other, act in context.active.items()
        )
        if not has_other:
            return None
        st = self.peers.get(peer)
        ewma_rtt = st.ewma_rtt if (st is not None and st.ewma_rtt is not None) else 0.25
        rate = st.prior_rate(now) if st is not None else None
        block_time = BLOCK_SIZE / max(rate, 16 * 1024) if rate else 0.5
        return _clamp(2.5 * ewma_rtt + 4.0 * block_time + 0.75, 1.5, 4.0)

    def _score_peer(self, peer, observations, now, context, *, optimistic=True) -> float:
        pred = self.predict_peer(peer, now, context)
        if pred is None:
            return 0.0
        rate, sigma, phi = pred
        obs = observations.get(peer)
        fails = obs.failures if obs is not None else 0
        hazard = self.net.predict_hazard(phi)
        hazard_penalty = 0.55 if optimistic else 0.85
        reliability = max(0.15, 1.0 - hazard_penalty * hazard)
        # Neural-LinUCB score scaled by calibrated reliability (1 - hazard).
        # Fade explicit cold-start failure backoff as hazard head learns so
        # failures (already encoded in x[8]) are not double-penalized.
        bonus = self.exploration_beta * sigma if optimistic else -0.35 * sigma
        prior_fail_weight = 1.0 / (1.0 + 0.2 * self.net.hazard_updates)
        return math.exp(math.log(max(rate, 1.0)) + bonus) * reliability / (1.0 + prior_fail_weight * fails)

    def choose(self, peers, observations):
        unseen = [p for p in peers if p not in self.peers or self.peers[p].prior_rate() is None]
        if unseen:
            return unseen[0]
        now = self.clock()
        return max(peers, key=lambda p: self._score_peer(p, observations, now, None, optimistic=True))

    def choose_with_context(self, peers, observations, context):
        self._remember_context(context)
        now = context.now if context.now > 0 else self.clock()

        known = [p for p in peers if p in self.peers and self.peers[p].prior_rate() is not None]
        unseen = [p for p in peers if p not in self.peers or self.peers[p].prior_rate() is None]

        # Explore unseen peers while enough work remains to amortize a 1-piece probe.
        if unseen and (not known or context.unclaimed_count > max(2, context.concurrency)):
            goodput = self._instant_goodput(now)
            if not known or not goodput or self._remaining_bytes(context) / goodput > max(0.35, 2.0 * self._median_min_rtt()):
                return unseen[0]
        if not known:
            return self.choose(peers, observations)

        near_tail = context.unclaimed_count <= 2 * context.concurrency
        peer = max(known, key=lambda p: self._score_peer(p, observations, now, context, optimistic=not near_tail))
        if context.active and self._too_slow_for_tail(peer, context, now):
            self.deferrals += 1
            return None
        return peer

    def _faster_goodput(self, peer, peer_rate: float, context, now: float) -> float:
        """Estimated aggregate delivery rate of actively progressing peers >= peer_rate."""
        total = 0.0
        for other, act in context.active.items():
            if other == peer:
                continue
            st_other = self.peers.get(other)
            rtt_other = st_other.ewma_rtt if (st_other is not None and st_other.ewma_rtt is not None) else 0.1
            stall_limit = max(0.5, 2.5 * rtt_other)
            if act.last_progress > 0.0 and now - act.last_progress > stall_limit:
                continue  # A silent/stalled peer must not hold up fallback work.
            pred = self.predict_peer_fast(other, now, context)
            if pred is not None and pred[0] >= peer_rate * 0.9:
                total += pred[0]
        if total > 0:
            return total
        # If every active peer other than `peer` is stalled, do not defer healthy work.
        if any(p != peer and a.last_progress > 0.0 and now - a.last_progress > 0.5
               for p, a in context.active.items()):
            return 0.0
        gp = self._instant_goodput(now)
        return max(0.0, (gp or 0.0) - peer_rate)

    def _too_slow_for_tail(self, peer, context, now: float) -> bool:
        """Exact makespan check: would handing another piece to `peer` delay completion?"""
        if context.unclaimed_count > max(4, 2 * context.concurrency):
            return False
        pred = self.predict_peer(peer, now, context)
        if pred is None:
            return False
        rate, sigma, _ = pred
        lcl_rate = math.exp(math.log(max(rate, 1.0)) - 0.35 * sigma)
        active = context.active.get(peer)
        queued_on_peer = max(0, active.size - active.received) if active is not None else 0
        time_with = (queued_on_peer + context.piece_size) / max(lcl_rate, 1.0)

        faster_gp = self._faster_goodput(peer, rate, context, now)
        if faster_gp <= 0:
            return False
        # Remaining bytes excluding what `peer` is already finishing.
        other_in_flight = sum(max(0, a.size - a.received)
                              for p, a in context.active.items() if p != peer)
        rem_bytes = context.unclaimed_count * context.piece_size + other_in_flight
        time_without = rem_bytes / faster_gp
        return time_with > 1.15 * time_without

    def continue_stream_fast(self, peer, unclaimed_count, concurrency, idle, unexplored_count,
                             max_connections, remaining_bytes):
        """continue_stream() without building a SchedulingContext.

        Returns True only for the far-from-tail case the full decision accepts
        immediately; None means the caller must build the context and ask
        continue_stream() (near tail, idle peers, or unexplored peers).
        """
        if (unclaimed_count > max(4, 2 * concurrency)
                and not idle and unexplored_count == 0):
            self._last_context_unexplored = 0
            self._last_max_connections = max_connections
            self._last_remaining_bytes = remaining_bytes
            if self._last_total_pieces > 0:
                self._last_rem_frac = _clamp(unclaimed_count / self._last_total_pieces, 0.0, 1.0)
            return True
        return None

    def continue_stream(self, peer, context, idle) -> bool:
        """Decide before claiming another piece: stop for tail, faster idle, or +EV exploration."""
        self._remember_context(context, peer)
        if (context.unclaimed_count > max(4, 2 * context.concurrency)
                and not idle and context.unexplored_count == 0):
            return True
        now = context.now if context.now > 0 else self.clock()

        pred = self.predict_peer_fast(peer, now, context)
        if pred is None:
            return True
        rate, _ = pred

        if self._too_slow_for_tail(peer, context, now):
            self.stops += 1
            return False

        # Yield slot to a much faster idle peer or a pre-dialed unseen peer when full.
        if len(context.active) >= context.concurrency:
            for other in idle:
                other_pred = self.predict_peer_fast(other, now, context)
                if other_pred is not None and other_pred[0] > 1.75 * rate:
                    self.rotations += 1
                    return False

            unseen_idle = [o for o in idle if o not in self.peers or self.peers[o].prior_rate() is None]
            if (unseen_idle or context.unexplored_count > 0) and self._is_bottom_active(peer, rate, context, now):
                if self._pandora_value(rate, context, max(len(unseen_idle), context.unexplored_count)):
                    self.rotations += 1
                    return False
        return True

    def _is_bottom_active(self, peer, rate: float, context, now: float) -> bool:
        """Only rotate/evict from the bottom quartile of active peers so fast core stays intact."""
        rates = []
        for other in context.active:
            if other == peer:
                rates.append(rate)
            else:
                p = self.predict_peer_fast(other, now, context)
                if p is not None:
                    rates.append(p[0])
        if len(rates) < 2:
            return False
        rates.sort()
        cutoff_idx = max(0, len(rates) // 4)
        return rate <= rates[cutoff_idx] * 1.05

    def abandon(self, peer, rate, context, idle) -> bool:
        """End a slow stream mid-piece for tail stragglers, faster idle, or early slow-probe cut."""
        self._remember_context(context, peer)

        active = context.active.get(peer)
        if active is None:
            return False
        now = context.now if context.now > 0 else self.clock()
        st = self.peers.get(peer)

        # Avoid falsely cutting a high-RTT fast peer on its very first block before drain rate exists.
        if st is not None and st.verified_samples == 0 and len(st.arrivals) < 2:
            elapsed = now - st.stream_started if st.stream_started > 0 else 0.0
            if elapsed < 0.9:
                return False

        # Prefer RTT-deconvolved drain rate over raw delivered/elapsed when available.
        est_rate = st.drain_rate if (st is not None and st.drain_rate is not None and len(st.arrivals) >= 2) else rate
        if est_rate <= 0:
            return False

        remaining_piece = max(0, active.size - active.received)
        projected = remaining_piece / est_rate
        if projected < 0.25:
            return False

        # 1. Tail straggler check: abandon if finishing this piece delays the whole download.
        faster_gp = self._faster_goodput(peer, est_rate, context, now)
        if faster_gp > 0:
            other_in_flight = sum(max(0, a.size - a.received)
                                  for p, a in context.active.items() if p != peer)
            rem_bytes = context.unclaimed_count * context.piece_size + other_in_flight
            finish_without = rem_bytes / faster_gp
            reclaim_time = active.size / max(faster_gp / max(1, len(context.active) - 1), est_rate)
            if projected > max(0.5, 2.0 * finish_without) and projected > 1.8 * reclaim_time:
                self.abandons += 1
                return True

        # 2. Faster idle peer check when slots are saturated (avoid wasting >50% of a piece).
        invested_frac = active.received / max(1, active.size)
        if len(context.active) >= context.concurrency and invested_frac <= 0.50:
            for other in idle:
                other_pred = self.predict_peer_fast(other, now, context)
                if other_pred is not None and other_pred[0] > 3.0 * est_rate and projected > 0.6:
                    self.abandons += 1
                    return True

        # 3. Early slow-probe cut: ONLY when all transfer slots are full (never kill a
        #    scarce live peer on a sparse DHT swarm when empty slots are available!).
        unseen_idle = [o for o in idle if o not in self.peers or self.peers[o].prior_rate() is None]
        unexplored = max(len(unseen_idle), context.unexplored_count)
        if (len(context.active) >= context.concurrency
                and unexplored > 0 and invested_frac <= 0.25 and projected > 1.0
                and self._is_bottom_active(peer, est_rate, context, now)):
            if self._pandora_value(est_rate, context, unexplored, waste_bytes=active.received):
                self.abandons += 1
                self.explorer_cuts += 1
                return True

        return False

    def evict_idle(self, idle_connected, context, unexplored_count: int):
        """Nominate the slowest idle connected peer to close when at max_connections."""
        self._remember_context(context)
        self._last_context_unexplored = unexplored_count
        if not idle_connected or unexplored_count <= 0:
            return None
        now = context.now if context.now > 0 else self.clock()
        measured = []
        for peer in idle_connected:
            pred = self.predict_peer_fast(peer, now, context)
            if pred is not None:
                measured.append((pred[0], peer))
        if not measured:
            return None
        measured.sort(key=lambda item: item[0])
        worst_rate, worst_peer = measured[0]
        if self._pandora_value(worst_rate, context, unexplored_count):
            self.evictions += 1
            self.evicted_peers.add(worst_peer)
            return worst_peer
        return None

    def evict_active(self, active_peers, context, unexplored_count: int):
        """Nominate a persistently slow bottom-decile active peer to replace with an unexplored peer."""
        self._remember_context(context)
        self._last_context_unexplored = unexplored_count
        if unexplored_count <= 0 or len(active_peers) < 8:
            return None
        if context.unclaimed_count <= max(4, context.concurrency // 2):
            return None
        now = context.now if context.now > 0 else self.clock()
        if now - self._last_active_evict < 2.0:
            return None
        measured = []
        eligible = []
        for peer in active_peers:
            st = self.peers.get(peer)
            pred = self.predict_peer_fast(peer, now, context)
            if st is None or pred is None:
                continue
            rate = pred[0] * (0.75 if st.isolated_congestion else 1.0)
            measured.append(rate)
            act = context.active.get(peer)
            if act is None or st.stream_started <= 0.0 or now - st.stream_started < 4.0:
                continue
            if act.size > 0 and act.received > 0.35 * act.size:
                continue
            eligible.append((rate, peer, act.received))
        if len(measured) < 6 or not eligible:
            return None
        measured.sort()
        p75_rate = measured[(3 * len(measured)) // 4]
        eligible.sort(key=lambda item: item[0])
        worst_rate, worst_peer, waste = eligible[0]
        # Only evict genuinely slow bottom outliers (< 15% of active top-quartile rate,
        # or < 64 KiB/s and < 25% of top-quartile) so uniform swarms never churn.
        if worst_rate >= 0.25 * p75_rate:
            return None
        if worst_rate >= 65536.0 and worst_rate >= 0.15 * p75_rate:
            return None
        if self._pandora_value(worst_rate, context, unexplored_count, waste_bytes=waste):
            self._last_active_evict = now
            self.evictions += 1
            self.active_evictions += 1
            self.evicted_peers.add(worst_peer)
            return worst_peer
        return None

    def should_race_endgame(self, owner, helper, remaining_bytes: int, context) -> bool:
        """Predict whether racing `helper` on `owner`'s piece cuts tail ETA immediately.

        Uses FlowNet's reliability-adjusted rate + uncertainty estimates so a
        clearly faster/safer idle helper races without waiting out the fixed
        endgame silence delay.
        """
        if remaining_bytes <= 0 or owner == helper:
            return False
        now = context.now if context.now > 0 else self.clock()
        owner_pred = self.predict_peer(owner, now, context)
        helper_pred = self.predict_peer(helper, now, context)
        if owner_pred is None or helper_pred is None:
            return False
        o_rate, o_sigma, o_phi = owner_pred
        h_rate, _, h_phi = helper_pred
        o_hazard = self.net.predict_hazard(o_phi)
        h_hazard = self.net.predict_hazard(h_phi)
        o_lcl = math.exp(math.log(max(o_rate, 1.0)) - 0.35 * o_sigma) * max(0.15, 1.0 - 0.85 * o_hazard)
        h_eff = h_rate * max(0.15, 1.0 - 0.55 * h_hazard)
        owner_eta = remaining_bytes / max(o_lcl, 1.0)
        helper_eta = remaining_bytes / max(h_eff, 1.0)
        if owner_eta > max(0.12, 2.0 * helper_eta) or (o_hazard > 0.30 and owner_eta > 1.25 * helper_eta):
            self.predictive_races += 1
            return True
        return False

    def estimate_piece_eta(self, owner, remaining_bytes: int, now: float | None = None) -> float | None:
        """Fast remaining-ETA estimate for ranking single-owner pieces to co-download."""
        if remaining_bytes <= 0:
            return 0.0
        now = self.clock() if now is None else now
        pred = self.predict_peer_fast(owner, now)
        if pred is None:
            return None
        rate, _ = pred
        st = self.peers.get(owner)
        if st is not None and st.isolated_congestion:
            rate *= 0.75
        return remaining_bytes / max(rate, 1.0)

    def should_split_piece(self, owner, helper, unrequested_bytes: int,
                           piece_size: int, context) -> bool:
        """Decide whether `helper` should co-download the back half of `owner`'s large piece mid-download.

        Only triggers on large pieces (>= 512 KiB) with substantial unrequested tail
        when the owner is a slow/high-hazard straggler so healthy fast peers retain
        Tier 2 streaming SHA-1 and GIL-free reactor auto-step.
        """
        if owner == helper or piece_size < 512 * 1024:
            return False
        if unrequested_bytes < max(256 * 1024, piece_size // 2):
            return False
        now = context.now if (context is not None and context.now > 0) else self.clock()
        o_st = self.peers.get(owner)
        if o_st is None:
            return False
        if o_st.verified_samples == 0 and o_st.blocks_seen < 4:
            if o_st.stream_started <= 0.0 or now - o_st.stream_started < 0.5:
                return False
        owner_pred = self.predict_peer(owner, now, context)
        helper_pred = self.predict_peer(helper, now, context)
        if owner_pred is None or helper_pred is None:
            return False
        o_rate, _, o_phi = owner_pred
        h_rate, _, h_phi = helper_pred
        o_hazard = self.net.predict_hazard(o_phi)
        h_hazard = self.net.predict_hazard(h_phi)
        o_eff = o_rate * max(0.15, 1.0 - 0.70 * o_hazard) * (0.75 if o_st.isolated_congestion else 1.0)
        h_eff = h_rate * max(0.15, 1.0 - 0.55 * h_hazard)
        owner_eta = unrequested_bytes / max(o_eff, 1.0)
        helper_eta = unrequested_bytes / max(h_eff, 1.0)
        faster_enough = (
            owner_eta >= 3.0 * helper_eta
            or (o_hazard >= 0.40 and owner_eta >= 2.0 * helper_eta)
        )
        if not faster_enough:
            return False
        rem_torrent_eta = float("inf")
        if context is not None:
            goodput = self._instant_goodput(now)
            if goodput and goodput > 0:
                rem_torrent_eta = self._remaining_bytes(context) / goodput
        if owner_eta >= 3.0 or (owner_eta >= 0.50 and owner_eta >= 0.65 * rem_torrent_eta):
            return True
        return False

    def record_mid_split(self):
        self.mid_splits += 1

    def diagnostics(self) -> dict:
        measured = [p for p, st in self.peers.items() if st.prior_rate() is not None]
        windows = sorted(self.pipeline_for(p) for p in measured)
        return dict(
            slots=self.slots,
            accepted_slots=self.accepted,
            deferrals=self.deferrals,
            abandons=self.abandons,
            explorer_cuts=self.explorer_cuts,
            tail_stalls=self.tail_stalls,
            predictive_races=self.predictive_races,
            mid_splits=self.mid_splits,
            locality_hits=self.locality_hits,
            bufferbloat_events=self.bufferbloat_events,
            congestion_scale=round(self.congestion_scale, 3),
            sbd_correlation=round(self.sbd_correlation, 3) if self.sbd_correlation is not None else None,
            isolated_congestion_peers=self.isolated_congestion_peers,
            evictions=self.evictions,
            active_evictions=self.active_evictions,
            tail_stops=self.stops,
            rotations=self.rotations,
            learned_peers=len(measured),
            net_updates=self.net.updates,
            window_updates=self.net.window_updates,
            hazard_updates=self.net.hazard_updates,
            net_ema_log_error=round(self.net.ema_abs_error, 4),
            connect_timeout_s=round(self.connect_timeout(15.0), 2),
            epochs=list(self.history),
            median_window=windows[len(windows) // 2] if windows else None,
        )


FlowNetPolicy = NeuralPolicy
