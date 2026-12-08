# TrolleyPop — Monthly ALDI England Food & Soft-Drinks Price Feeds

Automated, self-healing monthly ALDI **England** grocery price scraper (`aldi.co.uk`, GBP £ only) publishing two strictly validated JSON feeds for the **TrolleyPop** Android app.

## Public Sync URLs
- **109-SKU TrolleyPop Sync Feed** *(paste into TrolleyPop -> Settings -> Optional: Monthly JSON Feed URL -> Sync from URL)*:
  ```text
  https://raw.githubusercontent.com/Veqtr0/trolleypop-aldi-prices/main/aldi-uk-prices.json
  ```
- **Full ALDI England 8-Aisle Food & Soft-Drinks Catalog**:
  ```text
  https://raw.githubusercontent.com/Veqtr0/trolleypop-aldi-prices/main/aldi-england-full-catalog.json
  ```

## Strict Filtering & Safety Guarantees
- **England & GBP (£) Lock:** Queries ONLY `aldi.co.uk` (GBP £) and optionally resolves a local England store via the `ALDI_STORE_POSTCODE` GitHub Secret (never hardcoded in the repository), falling back cleanly to general England `aldi.co.uk` walk-in pricing if store lookup is unavailable. Excludes Scotland-only, Northern Ireland, and Republic of Ireland (`aldi.ie` / EUR) lines.
- **8 Food & Soft-Drink Aisles Only:** `PRODUCE`, `BAKERY`, `MEAT_FISH`, `CHILLED`, `CUPBOARD`, `SNACKS`, `DRINKS` (soft drinks, water, squash, juice, tea, coffee, and milk alternatives ONLY), and `FROZEN`.
- **Zero Alcohol & Zero Toiletries Gate:** Hard-excludes ALL alcohol (including 0%/low-alcohol beers & wines), toiletries/health/beauty, household & cleaning, baby & nappies, pet food/care, tobacco/vapes, flowers/plants, and Specialbuys — verified by a strict post-scrape validation gate (`--validate-only`) on both files before any commit.
- **Zero-Breakage Fallback & Monthly Schedule:** Runs automatically on the **1st of every month at 04:00 UTC** (`cron: '0 4 1 * *'`) plus manual **Run workflow**, preserving previous valid prices/baselines on any failed lookup and committing only when actual item data changes.
