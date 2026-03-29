"""
Anomaly Scoring Pipeline
Reads device_hourly_metrics, builds time-series features,
runs Isolation Forest, writes results to anomaly_scores table.
"""

import json
import os
import psycopg2
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler
from datetime import timezone

DB_CONFIG = {
    "host":     os.getenv("PG_HOST",     "localhost"),
    "port":     int(os.getenv("PG_PORT", 5432)),
    "dbname":   os.getenv("PG_DB",       "network_telemetry"),
    "user":     os.getenv("PG_USER",     "telemetry"),
    "password": os.getenv("PG_PASSWORD", "telemetry"),
}

FEATURE_COLS = [
    "avg_cpu_pct",
    "avg_memory_pct",
    "total_errors",
    "total_packets",
    "total_bytes_in",
    "total_bytes_out",
    "flow_count",
    "event_count",
    "bytes_rolling_3",
    "packets_lag_1",
    "error_ratio",
]


def load_metrics(conn) -> pd.DataFrame:
    query = """
        SELECT device_id, hour_bucket,
               total_bytes_in, total_bytes_out, total_packets, total_errors,
               avg_cpu_pct, avg_memory_pct, flow_count, event_count
        FROM device_hourly_metrics
        ORDER BY device_id, hour_bucket
    """
    df = pd.read_sql(query, conn)
    df["hour_bucket"] = pd.to_datetime(df["hour_bucket"], utc=True)
    return df


def build_features(df: pd.DataFrame) -> pd.DataFrame:
    """Add time-series features per device."""
    result = []
    for device_id, group in df.groupby("device_id"):
        g = group.sort_values("hour_bucket").copy()

        # Rolling 3-hour average of bytes_in
        g["bytes_rolling_3"] = g["total_bytes_in"].rolling(3, min_periods=1).mean()

        # Lag feature: previous hour's packet count
        g["packets_lag_1"] = g["total_packets"].shift(1).fillna(0)

        # Error ratio: errors per packet (avoid division by zero)
        g["error_ratio"] = g["total_errors"] / (g["total_packets"].replace(0, 1))

        result.append(g)

    return pd.concat(result, ignore_index=True)


def run_isolation_forest(df: pd.DataFrame, contamination: float = 0.1):
    """Fit Isolation Forest and return scores + boolean flags."""
    X_raw = df[FEATURE_COLS].fillna(0).values

    # Normalize so byte-scale features don't dominate CPU/memory signals
    scaler = StandardScaler()
    X = scaler.fit_transform(X_raw)

    clf = IsolationForest(
        n_estimators=200,
        contamination=contamination,
        random_state=42,
    )
    clf.fit(X)

    # decision_function: negative = anomaly, positive = normal
    scores = clf.decision_function(X)
    # predict: -1 = anomaly, 1 = normal (respects contamination threshold)
    labels = clf.predict(X)
    is_anomaly = labels == -1

    return scores, is_anomaly


def write_scores(conn, df: pd.DataFrame, scores: np.ndarray, is_anomaly: np.ndarray):
    """Insert anomaly scores into anomaly_scores table."""
    cursor = conn.cursor()

    # Clear previous scores so we get fresh results each run
    cursor.execute("DELETE FROM anomaly_scores")

    insert_sql = """
        INSERT INTO anomaly_scores (device_id, ts, score, is_anomaly, features)
        VALUES (%s, %s, %s, %s, %s)
    """
    rows = []
    for i, row in df.iterrows():
        features_json = json.dumps({
            col: float(df.loc[i, col]) for col in FEATURE_COLS
        })
        rows.append((
            row["device_id"],
            row["hour_bucket"].to_pydatetime(),
            float(scores[i]),
            bool(is_anomaly[i]),
            features_json,
        ))

    cursor.executemany(insert_sql, rows)
    conn.commit()
    cursor.close()
    return len(rows)


def run():
    print("Connecting to PostgreSQL...")
    conn = psycopg2.connect(**DB_CONFIG)

    print("Loading device_hourly_metrics...")
    df = load_metrics(conn)
    if df.empty:
        print("No data in device_hourly_metrics. Run producers + transformation first.")
        conn.close()
        return

    print(f"Loaded {len(df)} rows across {df['device_id'].nunique()} devices.")

    print("Building time-series features...")
    df = build_features(df)

    print("Running Isolation Forest (contamination=0.1)...")
    scores, is_anomaly = run_isolation_forest(df)

    anomaly_count = int(is_anomaly.sum())
    print(f"Scored {len(df)} records — {anomaly_count} anomalies flagged ({anomaly_count/len(df)*100:.1f}%)")

    print("Writing results to anomaly_scores table...")
    written = write_scores(conn, df, scores, is_anomaly)
    print(f"Done. {written} records written.")

    # Print summary
    df["score"]      = scores
    df["is_anomaly"] = is_anomaly
    summary = df.groupby("device_id")["is_anomaly"].agg(["sum", "count"])
    summary.columns = ["anomalies", "total"]
    summary["pct"] = (summary["anomalies"] / summary["total"] * 100).round(1)
    print("\nAnomaly Summary by Device:")
    print(summary.to_string())

    conn.close()


if __name__ == "__main__":
    run()
