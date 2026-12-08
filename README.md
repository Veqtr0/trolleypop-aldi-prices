# TrolleyPop — Monthly ALDI UK Prices Feed

Automated, self-healing monthly ALDI UK grocery price scraper that publishes `aldi-uk-prices.json` (all 109 curated SKUs) for the **TrolleyPop** Android app.

## Public Sync URL (Paste into TrolleyPop)
```text
https://raw.githubusercontent.com/Veqtr0/trolleypop-aldi-prices/main/aldi-uk-prices.json
```

In **TrolleyPop**: open **Settings -> Optional: Monthly JSON Feed URL -> Sync from URL** and paste the URL above.

## How It Works
- **Live ALDI UK Pricing (`scripts/scrape_aldi_uk.py`):** Politely queries ALDI UK's public `api.aldi.co.uk/v3/product-search` JSON endpoint (`currency=GBP`, `serviceType=walk-in`) with rate-limiting (`0.45s` delay), matches by title + aisle category + pack size, converts GBP to integer `pricePence`, and flags current **ALDI Super 6** produce/meat promos (`"isSuperSix": true`).
- **Zero-Breakage Fallback Rule:** Always loads the previous `aldi-uk-prices.json` first. If any SKU lookup fails, temporarily 404s, or returns an out-of-range price (`< 10p` or `> 25000p`), the previous valid price (or baseline) is preserved so all 109 SKUs stay valid.
- **Strict Validation & Clean Commits (`.github/workflows/update-aldi-prices.yml`):** Runs automatically on the **1st of every month at 04:00 UTC** (plus manual **Run workflow** anytime), strictly validates UTF-8 JSON & TrolleyPop schema before writing, and commits/pushes **only when at least one item's price, pack size, stock, or Super 6 flag actually changed**.
