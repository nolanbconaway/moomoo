"""Measure CUDA memory used to load the scorer and embed one audio file."""

import argparse
from pathlib import Path

import torch

from moomoo_ml.scorer.scorer import Model


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("audio", type=Path, help="Audio file to score")
    parser.add_argument("--artifacts", type=Path, default=Path("artifacts/scorer"))
    args = parser.parse_args()

    if not torch.cuda.is_available():
        raise SystemExit("CUDA is not available.")

    device = "cuda"
    print(f"GPU: {torch.cuda.get_device_name(device)}")
    print(f"GPU total: {torch.cuda.get_device_properties(device).total_memory / 1024**3:.2f} GiB")
    torch.cuda.reset_peak_memory_stats(device)
    try:
        model = Model.from_artifacts(args.artifacts, device=device)
        print(f"Model allocated: {torch.cuda.memory_allocated(device) / 1024**3:.2f} GiB")
        result = model.score(args.audio)
        if not result.success:
            raise SystemExit(f"Scoring failed: {result.fail_reason}")
        torch.cuda.synchronize(device)
        print(f"Scored {result.duration_seconds} seconds of audio.")
    finally:
        print(f"Peak allocated: {torch.cuda.max_memory_allocated(device) / 1024**3:.2f} GiB")
        print(f"Peak reserved: {torch.cuda.max_memory_reserved(device) / 1024**3:.2f} GiB")


if __name__ == "__main__":
    main()
