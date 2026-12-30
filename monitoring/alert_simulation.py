import json

from pathlib import Path

from monitoring.monitor import generate_alerts

ROOT = Path(__file__).resolve().parents[1]

OUTPUT = ROOT / "outputs"
EVIDENCE = ROOT / "Evidence/Ushodaya"


def main():

    metrics = json.loads(
        (OUTPUT / "monitoring_metrics.json").read_text(
            encoding="utf-8"
        )
    )

    simulated = metrics.copy()

    simulated.update({
        "max_latency_seconds": 540,
        "late_events": 1,
        "backlog": 250,
        "invalid_lifecycle_events": 2,
        "dead_letter_messages": 3,
        "freshness_seconds": 1800,
        "failed_jobs": 1
    })

    alerts = generate_alerts(simulated)

    expected = {
        "HIGH_EVENT_LATENCY",
        "LATE_EVENTS_DETECTED",
        "HIGH_MESSAGE_BACKLOG",
        "INVALID_TRIP_LIFECYCLE",
        "DEAD_LETTER_MESSAGES",
        "STALE_DATA",
        "PIPELINE_FAILURE"
    }

    actual = {
        alert["alert_name"]
        for alert in alerts
    }

    assert actual == expected

    critical = sum(
        alert["severity"] == "CRITICAL"
        for alert in alerts
    )

    warnings = sum(
        alert["severity"] == "WARNING"
        for alert in alerts
    )

    assert critical == 4
    assert warnings == 3

    recovered = simulated.copy()

    recovered.update({
        "max_latency_seconds": 5,
        "late_events": 0,
        "backlog": 0,
        "invalid_lifecycle_events": 0,
        "dead_letter_messages": 0,
        "freshness_seconds": 5,
        "failed_jobs": 0
    })

    recovery_alerts = generate_alerts(recovered)

    assert len(recovery_alerts) == 0

    report = [
        "=" * 68,
        "CITYPULSE - CLOUD MONITORING ALERT SIMULATION",
        "CONTROLLED FAILURE INJECTION",
        "=" * 68,
        f"{'ALERT NAME':<32} {'SEVERITY':<12} {'VALUE':<10} STATUS",
        "-" * 68
    ]

    for alert in alerts:

        report.append(
            f"{alert['alert_name']:<32} "
            f"{alert['severity']:<12} "
            f"{alert['observed_value']:<10} DETECTED"
        )

    report.extend([
        "-" * 68,
        f"Total Alerts Generated    : {len(alerts)}",
        f"Critical Alerts           : {critical}",
        f"Warning Alerts            : {warnings}",
        f"Alerts After Recovery     : {len(recovery_alerts)}",
        "=" * 68,
        "Alert Detection           : PASSED",
        "Severity Classification   : PASSED",
        "Recovery Rule Validation  : PASSED",
        "=" * 68,
        "ALL 7 ALERT RULES VALIDATED SUCCESSFULLY",
        "=" * 68
    ])

    result = "\n".join(report)

    print(result)

    (OUTPUT / "simulated_alerts.json").write_text(
        json.dumps(alerts, indent=4),
        encoding="utf-8"
    )

    (OUTPUT / "recovered_alerts.json").write_text(
        json.dumps(recovery_alerts, indent=4),
        encoding="utf-8"
    )

    (EVIDENCE / "11_Alert_Simulation.txt").write_text(
        result + "\n",
        encoding="utf-8"
    )


if __name__ == "__main__":
    main()
