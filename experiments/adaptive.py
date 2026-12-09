"""Pre-submission policy. The forecast contains no realized failure or task index."""
import math
from pathlib import Path
from statistics import mean

DEFAULT_PROFILE = Path(__file__).resolve().parents[1] / "docs/evidence/adaptive-profile.json"


def choose(profile, rows, risk, restart_s, recovery_target_s=None):
    if not 0 <= risk <= 1:
        raise ValueError("--risk must be between 0 and 1")
    if not math.isfinite(restart_s) or restart_s < 0:
        raise ValueError("--restart-estimate must be finite and nonnegative")
    if recovery_target_s is not None and (not math.isfinite(recovery_target_s) or recovery_target_s <= 0):
        raise ValueError("--recovery-target must be positive and finite")
    if str(rows) not in profile:
        raise ValueError("No calibration for this row count. Available sizes: " + ", ".join(profile))

    scores = {}
    for mode in "ABC":
        samples = profile[str(rows)][mode]
        healthy = mean(samples["healthy_ms"])
        # Training removed the configured A/B wait, leaving actual scheduling overhead.
        wait = 0 if mode == "C" else 1000 * restart_s
        crash = mean(samples["crash_ms"]) + wait
        expected = (1 - risk) * healthy + risk * crash
        penalty = 0
        if recovery_target_s is not None:
            excess = [max(0, ms + wait - 1000 * recovery_target_s) for ms in samples["recovery_ms"]]
            penalty = risk * mean(excess)
        scores[mode] = dict(expected_ms=expected, penalty_ms=penalty, score_ms=expected + penalty)
    selected = min(scores, key=lambda mode: scores[mode]["score_ms"])
    return dict(policy="D", selected=selected, rows=rows, risk=risk, restart_estimate_s=restart_s,
                recovery_target_s=recovery_target_s, scores=scores)
