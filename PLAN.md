# Oracle of Polygon — Projektplan

Dieser Plan dokumentiert den ursprünglichen Vorschlag. Für die Freitagsdemo gelten [IMPLEMENTATION.md](IMPLEMENTATION.md) und die Checklisten von [Orlando](docs/orlando.md), [Peyman](docs/peyman.md) und [Fatih](docs/fatih.md).

Big-Data-Projekt (FHTW, Gruppe 4). Ziel: auf **Polymarket** (Prediction-Market) Wallets finden, die auffällig oft **billig, früh, groß und gegen die Masse** auf den späteren Gewinner setzen — ein mögliches Muster für Informationsvorsprung (Insider). Wir beweisen nichts, wir **finden Verdachts-Muster** und ranken Wallets.

Zweites Ergebnis nebenbei: **wie oft hat die Mehrheit (Crowd-Preis) recht?** Also wie gut ist die Schwarm-Vorhersage. Liefert ein Resultat auch dann, wenn sich wenig Verdächtiges zeigt.

---

## Architektur (Streaming-Pipeline)

```
Polymarket + Polygonscan APIs
        │  (Python Producer)
        ▼
      Kafka            ← Message-Bus, Topics: markets / trades / positions / wallets
        │
        ▼
      Spark            ← Structured Streaming: clean, join, Features, Score, simples ML
        │
        ▼
    ClickHouse         ← OLAP-Speicher: Trades, Wallet-Features, Suspicion-Scores, Crowd-Kalibrierung
        │
        ▼
     Grafana           ← Dashboards, liest direkt aus ClickHouse
```

**Warum so:** Kafka entkoppelt Ingest von Verarbeitung (robust, skaliert, Live + Backfill). Spark macht die eigentliche Big-Data-Verarbeitung. ClickHouse ist schnell für Aggregationen über viele Trades. Grafana gibt die Dashboards ohne eigenes Frontend.

---

## Wichtig vorab

- **Keine Krypto-Trades.** Ein Trade auf Polymarket ist eine Wette auf ein reales Ereignis (Politik, Wahlen, Welt). Krypto (USDC auf Polygon) ist nur die Zahlungsschiene. Reine Krypto-Preis-Märkte ("Bitcoin über 100k?") filtern wir in Spark raus.
- **Keine News-API.** News als Insider-Beweis ist unzuverlässig (man weiß nie welche Quelle wer nutzte). News komplett raus. Das Muster steckt in Polymarkts eigenen Daten. Es geht nicht um Sekunden — Wetten laufen Wochen bis Monate.
- **GitHub nur für Code.** Große Rohdaten NICHT ins Repo. Rohdaten fließen durch Kafka und landen in ClickHouse auf dem Cloud-Server. `data/` kommt in `.gitignore`.

---

## Datenquellen (mind. 2 laut Angabe)

| Quelle | Endpoint | Liefert | Rolle |
|---|---|---|---|
| Polymarket Gamma API | `gamma-api.polymarket.com` | Märkte, Kategorie, Start/End, resolution outcome | **Ground Truth**: wer hat gewonnen (ersetzt News) |
| Polymarket Data API v2 | `data-api.polymarket.com/v2` | Trades + Positionen pro Wallet (avg_price, PnL, timestamp) | **Verhalten**: billig/früh/groß/gegen Masse |
| Polygonscan API | `polygonscan.com` (gratis Key) | Wallet-Alter (erste TX), Funding-Quelle | **Account-Vorgeschichte**: wie jung/frisch (2. Datenquelle) |

Zusammenspiel: Gamma sagt *was rauskam* → Data-API sagt *wer wie gewettet hat* → Polygonscan sagt *wie alt die Wallet ist*. Zusammen = Verdachts-Score pro Wallet.

---

## Technik-Stack

- **Python** (requests, kafka-python, python-dotenv) für die Producer
- **Kafka** als Message-Bus (Topics)
- **Spark / PySpark** (Structured Streaming + MLlib) für Verarbeitung + Features + Score
- **ClickHouse** als OLAP-Speicher (clickhouse-connect aus Python)
- **Grafana** für Dashboards (liest ClickHouse)
- **scikit-learn** (Decision Tree) als simples Start-Modell, alternativ Spark MLlib
- Alles als **docker-compose** auf dem Cloud-Server, damit das Team denselben Stand hat

---

## Ablauf in Phasen

### Phase 1 — Infrastruktur / Setup
- **0. Scoping + Stichprobe:** Kategorien + Anzahl Märkte (z.B. 50 Politik) festlegen, Datenmenge schätzen.
- **1. Repo-Setup:** Struktur (`ingest/`, `spark/`, `clickhouse/`, `grafana/`), venv, `requirements.txt`.
- **1b. Config/Secrets:** `.env` (Polygonscan-Key, Kafka-Broker, ClickHouse-URI), `.gitignore`. Keys nie ins Repo.
- **Infra (docker-compose):** Kafka, Spark, ClickHouse, Grafana auf dem Cloud-Server hochziehen. Team-Zugang. Ein Stack, ein Datenstand.
- **7b. Spark aufsetzen:** PySpark lokal/Cluster, Mini-Testjob liest aus Kafka.

### Phase 2 — Ingest (API → Kafka)
- **2. Gamma Producer:** geschlossene Nicht-Krypto-Märkte ziehen → Topic `markets`.
- **3a. Trades Producer Prototyp:** Trades für EINEN Markt → Topic `trades` (zum Testen).
- **3b. Trades Producer voll:** alle Scope-Märkte mit Checkpoint/Resume → `trades`.
- **4. Positions Producer:** Positionen pro Wallet → Topic `positions`.
- **5. Wallet Producer:** Polygonscan Wallet-Alter + Funding, nur relevante Wallets, mit Cache → Topic `wallets`.

### Phase 3 — Processing (Spark)
- **7. Spark clean/join:** Topics konsumieren, Krypto-Märkte rausfiltern, dedupe, Trades mit Markt + Wallet joinen.
- **8. Features pro Wallet:** account_age, avg_entry_price bei Gewinnern (contrarian = niedrig), total_volume, n_markets, concentration, win_rate, repetition.
- **9. Label/Zielgröße:** definieren was "verdächtig" heißt (Heuristik oder unsupervised/Anomaly).
- **10. Decision Tree:** simples Modell (sklearn oder Spark MLlib), Train/Test, Metriken.
- **11. Score:** Verdachts-Score pro Wallet, Ranking.
- **12. Crowd-Kalibrierung:** wie oft hatte der Crowd-Preis recht, Buckets nach Wahrscheinlichkeit.

### Phase 4 — Storage (ClickHouse)
- **CH-Schema:** Tabellen anlegen (trades, wallet_features, suspicion_scores, crowd_calibration).
- **Spark → ClickHouse Sink:** verarbeitete Daten + Scores aus Spark nach ClickHouse schreiben.

### Phase 5 — Visualisierung (Grafana)
- **Grafana-Datasource:** ClickHouse anbinden.
- **13. Dashboards:** Ranking verdächtiger Wallets, Crowd-Treffsicherheit, Live-Trade-Volumen.

### Phase 6 — Abschluss
- **14. Kurzbericht:** Ergebnisse, Methodik, Grenzen (Wallet ≠ Mensch, Verdacht kein Beweis).
- **16. Pipeline-Orchestrierung:** alles am Stück startbar (docker-compose + Startreihenfolge).
- **17. Team-Aufgabenverteilung:** wer macht was (3 Personen).

### Phase 7 — Später / optional
- **15. Live- vs Backfill-Modus:** historische Märkte nachladen + Live-Trades laufend streamen.
- **18. Multi-Wallet-Erkennung (optional):** Wallets mit gleicher Funding-Quelle clustern = evtl. dieselbe Person.

---

## Grenzen (ehrlich)

- **Wallet ≠ Mensch.** Ein Mensch kann viele Wallets haben. Wir liefern ein **Verdachts-Ranking**, keinen Beweis.
- **"Treffsicher" kann Skill oder Glück sein.** Verdacht entsteht durch **Wiederholung**.
- **Rate-Limits + Paginierung** bei den APIs → Producer mit Pause, Checkpoint/Resume.

---

## Board

Die Issues zum ursprünglichen Vorschlag stehen im [GitHub Project](https://github.com/orgs/fhtw-bid-2027-big-data/projects/2).
