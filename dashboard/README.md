# HKJC Racing Data Dashboard (React snapshot)

Portfolio snapshot showcase. No live database connection.

## Run
```bash
npm install
npm run dev
```
Open http://127.0.0.1:5173

## Pages
Overview, Races, Horses, Jockeys, Trainers, Draw Bias, Odds Calibration,
Vet Return, Pipeline, Data Dictionary. Every sidebar item is clickable.

## Data scope
- Races / Horses / Jockeys / Trainers: latest 500 completed races
  (2026-04-29 to 2026-12-16) exported from mart.race_summary.
- Draw Bias: full mart.draw_bias export, 171 cells.
- Vet Return: full mart.vet_return export, 16 groups.
- Form, freshness and odds bins: verified production snapshot.
