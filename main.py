import argparse


def main():

    parser = argparse.ArgumentParser(
        description="CityPulse GCP Mobility Pipeline"
    )

    parser.add_argument(
        "--mode",
        choices=["sample", "full"],
        default="sample",
        help="Choose sample or full team execution"
    )

    args = parser.parse_args()

    if args.mode == "sample":

        from orchestration.pipeline import run_pipeline

        run_pipeline()

    else:

        from orchestration.full_pipeline import run_full_pipeline

        run_full_pipeline()


if __name__ == "__main__":
    main()
