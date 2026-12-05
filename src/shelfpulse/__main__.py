"""Rich CLI entrypoint for ShelfPulse: python -m shelfpulse run [--inject-bad-data] [--reset]."""

from __future__ import annotations

import argparse
import sys

from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from shelfpulse.config import GeneratorConfig, PipelineConfig
from shelfpulse.generator import generate_dataset
from shelfpulse.pipeline import ShelfPulsePipeline

console = Console()


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m shelfpulse",
        description="ShelfPulse - Philippine FMCG Medallion ETL Pipeline & Data Quality CLI",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    run_cmd = sub.add_parser("run", help="Run the end-to-end medallion ETL pipeline.")
    run_cmd.add_argument(
        "--inject-bad-data",
        action="store_true",
        help="Generate and drop a high-defect batch before running to trigger DQ failures and quarantine.",
    )
    run_cmd.add_argument(
        "--reset",
        action="store_true",
        help="Reset the DuckDB warehouse before running.",
    )
    run_cmd.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Random seed when auto-generating synthetic data (default: 42).",
    )

    gen_cmd = sub.add_parser("generate", help="Generate 30 days of synthetic Philippine FMCG data.")
    gen_cmd.add_argument("--days", type=int, default=30, help="Number of days to generate (default: 30).")
    gen_cmd.add_argument("--seed", type=int, default=42, help="Random seed (default: 42).")
    gen_cmd.add_argument(
        "--clean",
        action="store_true",
        help="Remove existing raw files before generating.",
    )

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    config = PipelineConfig()
    pipeline = ShelfPulsePipeline(config)

    if args.command == "generate":
        if args.clean:
            pipeline.reset_warehouse(clear_raw_data=True)
        gen_cfg = GeneratorConfig(days=args.days, seed=args.seed)
        info = generate_dataset(pipeline.raw_dir, gen_cfg)
        console.print(
            Panel.fit(
                f"[bold green]Synthetic dataset generated[/bold green]\n"
                f"Directory: [cyan]{pipeline.raw_dir}[/cyan]\n"
                f"Files written: [bold]{info['files_written']}[/bold]\n"
                f"Transaction rows: [bold]{info['total_transaction_rows']:,}[/bold]\n"
                f"Date range: {info['start_date']} to {info['end_date']}\n"
                f"Missing convenience days: {', '.join(info['missing_convenience_days']) or 'None'}\n"
                f"Late-arriving batches: {', '.join(info['late_arriving_days']) or 'None'}",
                title="ShelfPulse Generator",
                border_style="cyan",
            )
        )
        return 0

    if args.command == "run":
        console.print(
            Panel.fit(
                f"[bold]Starting ShelfPulse Medallion Pipeline[/bold]\n"
                f"Warehouse: [cyan]{pipeline.warehouse_path}[/cyan]\n"
                f"Backend: [magenta]{config.storage.backend}[/magenta] | "
                f"Reset: {args.reset} | Inject bad data: {args.inject_bad_data}",
                title="ShelfPulse ETL",
                border_style="blue",
            )
        )

        summary = pipeline.run(
            inject_bad_data=args.inject_bad_data,
            reset=args.reset,
            seed=args.seed,
        )

        step_table = Table(title=f"Run {summary.run_id} - Step Execution Summary")
        step_table.add_column("Step", style="cyan", no_wrap=True)
        step_table.add_column("Attempt", justify="right")
        step_table.add_column("Status", justify="center")
        step_table.add_column("Duration (ms)", justify="right")
        step_table.add_column("Details")

        for st in summary.steps:
            color = "green" if st.status == "SUCCESS" else "red"
            step_table.add_row(
                st.step_name,
                str(st.attempt),
                f"[{color}]{st.status}[/{color}]",
                f"{st.duration_ms:.1f}",
                st.message,
            )

        console.print(step_table)

        score_color = "green" if summary.dq_score >= 95 else ("yellow" if summary.dq_score >= 85 else "red")
        console.print(
            Panel.fit(
                f"Status: [bold green]{summary.status}[/bold green] in [bold]{summary.duration_sec:.2f}s[/bold]\n"
                f"Files: {summary.files_ingested} ingested / {summary.files_skipped} skipped "
                f"(out of {summary.files_discovered})\n"
                f"Rows: [bold]{summary.rows_in:,}[/bold] in -> "
                f"[green]{summary.rows_out:,}[/green] clean / "
                f"[yellow]{summary.rows_quarantined:,}[/yellow] quarantined\n"
                f"Data Quality Score: [bold {score_color}]{summary.dq_score:.2f}%[/bold {score_color}] "
                f"(rules: {summary.dq_rules_evaluated}, fail: {summary.dq_rules_failed}, warn: {summary.dq_rules_warned})",
                title="Run Summary",
                border_style=score_color,
            )
        )
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
