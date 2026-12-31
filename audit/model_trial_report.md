# Isolated Blind Model Trial Report

## Protocol

This trial ran an independent external AI model (`gpt-6.3-astra` via OpenAI Codex CLI `--json`) inside a physically isolated clean-room workspace containing only the starter source tree and task environment. Hidden tests, solutions, checkpoints, and audit files were absent during every model turn and were never shown or applied to the trial workspace.

## Measured Results

| Step | Stage | Model | Input / Output Tokens (API Metered) | Wall Time | Outcome |
| ---: | :--- | :--- | :--- | ---: | :--- |
| 1 | blind_model_attempt_M1 | gpt-6.3-astra | 17563 / 281 | 9.494 s | edited 1 file(s) |
| 2 | blind_model_attempt_M2 | gpt-6.3-astra | 17686 / 734 | 19.118 s | edited 1 file(s) |
| 3 | blind_model_attempt_M3 | gpt-6.3-astra | 16926 / 79 | 6.37 s | edited 0 file(s) |
| 4 | blind_model_attempt_M4 | gpt-6.3-astra | 18053 / 3280 | 69.628 s | edited 4 file(s) |
| 5 | blind_model_live_grading | gpt-6.3-astra (cumulative clean-room diff) | 0 / 0 | 43.154 s | exit 1; PASS test_outputs.py::test_zero_amount_quarantined / RESULT passed=60 failed=24 elapsed_s=4.636 |

## Calibration Summary

- Total API-metered tokens consumed: `70228` input tokens, `4374` output tokens.
- Distinct files modified autonomously by the blind model: `6` (`environment/pipeline/digest.py, environment/pipeline/ingest.py, environment/pipeline/label_join.py, environment/pipeline/records.py, environment/pipeline/snapshot.py, environment/pipeline/window.py`).
- Complete unified diff preserved in `audit/model_trial_diff.patch` (`15225` bytes), verified clean with `git apply --check`.
- Final blind model live grading outcome: `exit 1` (`exit 1; PASS test_outputs.py::test_zero_amount_quarantined | RESULT passed=60 failed=24 elapsed_s=4.636`).
