import psycopg2
import pandas as pd
from datetime import datetime
import uuid

DB_CONFIG = {
    "host": "postgres", "port": 5432,
    "database": "auto_warehouse", "user": "admin", "password": "admin",
}


def run_quality_checks():
    conn = psycopg2.connect(**DB_CONFIG)
    df = pd.read_sql("SELECT * FROM gold_annonces", conn)

    results = []
    total = len(df)
    run_id = datetime.now().strftime("ge_%Y%m%d_%H%M%S_") + uuid.uuid4().hex[:6]

    def check(name, condition, dimension):
        passed = int(condition.sum()) if total > 0 else 0
        failed = total - passed
        rate = round(passed / total * 100, 2) if total > 0 else 0.0
        status = "passed" if rate >= 80 else "failed"
        results.append({
            "check": name,
            "dimension": dimension,
            "passed": passed,
            "failed": failed,
            "rate_%": rate,
            "status": "✅ PASS" if status == "passed" else "❌ FAIL",
            "_db_status": status,
        })

    if total > 0:
        # ── Complétude ────────────────────────────────────────────────
        check("Titre non vide",    df["titre"].notna(),    "Complétude")
        check("Prix renseigné",    df["prix"].notna(),     "Complétude")
        check("Source renseignée", df["source"].notna(),   "Complétude")
        check("URL renseignée",    df["url"].notna(),      "Complétude")

        # ── Validité ──────────────────────────────────────────────────
        check("Prix > 0",          df["prix"] > 0,                 "Validité")
        check("Année valide",      df["annee"].between(1990, 2026), "Validité")
        check("Kilométrage >= 0",  df["kilometrage"].fillna(0) >= 0, "Validité")

        # ── Cohérence ─────────────────────────────────────────────────
        check("Prix cohérent (< 5M DH)", df["prix"] < 5_000_000,      "Cohérence")
        check("Titre > 5 caractères",    df["titre"].str.len() > 5,   "Cohérence")

        # ── Unicité ───────────────────────────────────────────────────
        dup_urls = int(df["url"].duplicated().sum())
        rate_u = round((total - dup_urls) / total * 100, 2)
        results.append({
            "check": "URLs uniques",
            "dimension": "Unicité",
            "passed": total - dup_urls,
            "failed": dup_urls,
            "rate_%": rate_u,
            "status": "✅ PASS" if dup_urls == 0 else "❌ FAIL",
            "_db_status": "passed" if dup_urls == 0 else "failed",
        })

        # Sauvegarder dans data_quality_reports pour le Dashboard Streamlit
        cur = conn.cursor()
        for r in results:
            cur.execute("""
                INSERT INTO data_quality_reports
                    (run_id, table_name, check_name, dimension, passed, failed, rate_percent, status)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """, (
                run_id, "silver_to_gold", r["check"], r["dimension"],
                r["passed"], r["failed"], r["rate_%"], r["_db_status"],
            ))
        conn.commit()
        cur.close()

    conn.close()

    report = pd.DataFrame(results).drop(columns=["_db_status"], errors="ignore")
    print("\n" + "=" * 60)
    print("       RAPPORT QUALITÉ DES DONNÉES (Great Expectations)")
    print("=" * 60)
    if not report.empty:
        print(report.to_string(index=False))
    else:
        print("⚠️ Aucune annonce à analyser.")
    print(f"\nTotal annonces analysées : {total}")
    print(f"Date du rapport : {datetime.now()}")
    print("=" * 60)
    return report


if __name__ == "__main__":
    run_quality_checks()
