# Oracle of Polygon — Projektplan

Big-Data-Projekt (FHTW, Gruppe 4). Ziel: auf **Polymarket** (Prediction-Market) Wallets finden, die auffällig oft **billig, früh, groß und gegen die Masse** auf den späteren Gewinner setzen — ein mögliches Muster für Informationsvorsprung (Insider). Wir beweisen nichts, wir **finden Verdachts-Muster** und ranken Wallets.

Zweites Ergebnis nebenbei: **wie oft hat die Mehrheit (Crowd-Preis) recht?** Also wie gut ist die Schwarm-Vorhersage. Liefert ein Resultat auch dann, wenn sich wenig Verdächtiges zeigt.

---

## Wichtig vorab

- **Keine Krypto-Trades.** Ein Trade auf Polymarket ist eine Wette auf ein reales Ereignis (Politik, Wahlen, Welt). Krypto (USDC auf Polygon) ist nur die Zahlungsschiene. Reine Krypto-Preis-Märkte ("Bitcoin über 100k?") filtern wir raus.
- **Keine News-API.** Diskussion im Team: News als Insider-Beweis ist unzuverlässig (man weiß nie welche Quelle wer nutzte, es gibt immer eine schnellere). Lösung: News komplett raus. Das Muster steckt in Polymarkts eigenen Daten. Es geht nicht um Sekunden — Wetten laufen Wochen bis Monate.
- **GitHub nur für Code.** Große Rohdaten NICHT ins Repo (Limit 100 MB/Datei). Die liegen in einer geteilten MongoDB auf einem Cloud-Server. `data/` kommt in `.gitignore`.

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

- **Python** (requests, pandas, pyarrow, scikit-learn, matplotlib)
- **MongoDB** (geteilt auf Cloud-Server) für Rohdaten
- **Parquet** für aufbereitete Daten
- **PySpark** fürs Big-Data-Verfahren
- **Decision Tree** (sklearn) als simples Start-Modell, ggf. später Random/Isolation Forest

---

## Ablauf in Phasen

### Phase 1 — Daten sammeln
Erst Scope klein halten, dann skalieren.

- **0. Scoping + Stichprobe:** Kategorien + Anzahl Märkte (z.B. 50 Politik) festlegen, Datenmenge schätzen. Verhindert dass der Pull sofort explodiert.
- **1. Repo-Setup:** Struktur (`extract/`, `clean/`, `analyze/`, `data/`), venv, `requirements.txt`.
- **1b. Config/Secrets:** `.env` (Polygonscan-Key, Mongo-URI), `.gitignore`. Keys nie ins Repo.
- **2. Gamma API:** geschlossene Nicht-Krypto-Märkte ziehen (Frage, Kategorie, condition_id, outcome). Paginierung.
- **3a. Trades Prototyp:** Trades für EINEN Markt ziehen, zum Testen/Validieren.
- **3b. Trades voller Lauf:** alle Scope-Märkte mit **Checkpoint/Resume** (bei Abbruch weitermachen). Der dickste Brocken.
- **4. Positionen:** pro Wallet avg_price, entry_cost, PnL, status.
- **5. Polygonscan:** Wallet-Alter + Funding, nur relevante Wallets, mit **Cache** (schon geholte nicht erneut).
- **6. MongoDB:** alle Roh-JSON in Collections laden.
- **7. Clean → Parquet:** Vollständigkeit prüfen (fehlende Trades, mehrdeutige Resolutions, Multi-Wallet), mergen, Parquet schreiben, deskriptive Stats.
- **7b. Spark aufsetzen:** PySpark lokal, Mini-Testjob liest Parquet.
- **Shared MongoDB:** auf Cloud-Server (Oracle/Hetzner), Team-Zugang, URI im `.env`. Damit alle 3 denselben Datenstand haben.

### Phase 2 — Features + simples ML
- **8. Features pro Wallet:** account_age, avg_entry_price bei Gewinnern (contrarian = niedrig), total_volume, n_markets, concentration, win_rate, repetition.
- **9. Label/Zielgröße:** definieren was "verdächtig" heißt (Heuristik-Label oder unsupervised/Anomaly). Entscheidung dokumentieren.
- **10. Decision Tree:** sklearn, Train/Test-Split, Metriken. Start simpel.
- **11. Score + Ranking:** Modell auf alle Wallets, Verdachts-Score, Ranking "Top verdächtige Wallets" + Drill-down pro Markt.
- **12. Mehrheit-Treffer:** wie oft hatte der Crowd-Preis recht, Buckets nach Wahrscheinlichkeit, Trefferquote je Bucket.

### Phase 3 — Visualisierung + Bericht
- **13. Charts:** Ranking, Contrarian-Einstieg vs Auszahlung, Crowd-Treffsicherheit.
- **14. Kurzbericht:** Ergebnisse, Methodik, Grenzen (Wallet ≠ Mensch, Verdacht kein Beweis).
- **16. Pipeline-Orchestrierung:** `run_all` / Makefile, Extract → Clean → Analyze am Stück.
- **17. Team-Aufgabenverteilung:** wer macht was (3 Personen).

### Phase 4 — Später / optional
- **15. Streaming (später):** Live-Trades pollen/WebSocket, Score laufend aktualisieren. Nur nach den Basics.
- **18. Multi-Wallet-Erkennung (optional):** Wallets mit gleicher Funding-Quelle clustern = evtl. dieselbe Person mit mehreren Wallets. Stärkt das Signal.

---

## Grenzen (ehrlich)

- **Wallet ≠ Mensch.** Ein Mensch kann viele Wallets haben. Wir liefern ein **Verdachts-Ranking**, keinen Beweis.
- **"Treffsicher" kann Skill oder Glück sein.** Ein einzelner Treffer gegen die Masse ist nicht verdächtig. Verdacht entsteht durch **Wiederholung**.
- **Rate-Limits + Paginierung** bei den APIs → Batch-Läufe mit Pause, nicht ein Riesen-Call.

---

## Board

Alle Tasks als Issues: https://github.com/orgs/fhtw-bid-2027-big-data/projects/2
