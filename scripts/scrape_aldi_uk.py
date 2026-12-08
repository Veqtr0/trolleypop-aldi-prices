#!/usr/bin/env python3
"""
Self-healing monthly ALDI UK grocery price scraper for TrolleyPop.

Queries ALDI UK's public product-search endpoint (`api.aldi.co.uk/v3/product-search`,
`currency=GBP`, `serviceType=walk-in`) politely with rate-limiting, detects live
ALDI UK Super 6 produce/meat discounts, and writes a strictly validated
`aldi-uk-prices.json` covering all 109 TrolleyPop SKUs.

Zero-breakage fallback rule:
  - Loads existing `aldi-uk-prices.json` first.
  - If any SKU lookup fails, returns no confident match, is out of range
    (< 10p or > 25000p), or temporarily errors, preserves the previous valid
    price (or curated baseline) so all 109 SKUs remain present and valid.
  - Validates UTF-8 JSON and exact TrolleyPop schema before atomic write.
  - Leaves `aldi-uk-prices.json` untouched if no item fields changed (unless
    `--force` is passed or the file does not exist yet).
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any

SCHEMA_VERSION = 1
CADENCE = "monthly"
MIN_PRICE_PENCE = 10
MAX_PRICE_PENCE = 25000
REQUEST_DELAY_SECONDS = 0.45
HTTP_TIMEOUT_SECONDS = 20
ALDI_SEARCH_BASE = "https://api.aldi.co.uk/v3/product-search"
ALDI_ALLOWED_LIMIT = 24  # ALDI UK v3 requires limit in [12, 16, 24, 30, 32, 48, 60]
USER_AGENT = "TrolleyPop-MonthlyPriceSync/1.0 (+https://github.com/Veqtr0/trolleypop-aldi-prices)"


@dataclass(frozen=True)
class SkuSpec:
    sku: str
    name: str
    pack_size: str
    aisle: str
    baseline_pence: int
    search_query: str = ""  # Optional cleaner query override for ALDI search


# Exact 109 ALDI UK SKU reference catalogue for TrolleyPop
CATALOGUE: tuple[SkuSpec, ...] = (
    # Produce (22)
    SkuSpec("p_baby_tomatoes", "Baby Plum Tomatoes", "325g", "Produce", 95),
    SkuSpec("p_red_onions", "Red Onions", "1kg", "Produce", 99),
    SkuSpec("p_brown_onions", "Brown Onions", "1kg", "Produce", 95),
    SkuSpec("p_garlic", "Garlic Bulbs", "4 pack", "Produce", 95, "Garlic 4"),
    SkuSpec("p_mixed_peppers", "Mixed Bell Peppers", "3 pack", "Produce", 169, "Mixed Peppers 3"),
    SkuSpec("p_broccoli", "Broccoli Head", "360g", "Produce", 79, "Broccoli"),
    SkuSpec("p_baby_spinach", "Baby Leaf Spinach", "240g", "Produce", 99, "Baby Spinach"),
    SkuSpec("p_mushrooms", "Closed Cup Mushrooms", "400g", "Produce", 109),
    SkuSpec("p_carrots", "British Carrots", "1kg", "Produce", 69, "Carrots 1kg"),
    SkuSpec("p_baby_potatoes", "Baby New Potatoes", "1kg", "Produce", 119, "Baby Potatoes"),
    SkuSpec("p_baking_potatoes", "Baking Potatoes", "4 pack", "Produce", 79),
    SkuSpec("p_sweet_potatoes", "Sweet Potatoes", "1kg", "Produce", 129),
    SkuSpec("p_courgettes", "Courgettes", "3 pack", "Produce", 149),
    SkuSpec("p_mixed_salad", "Bistro Salad Bag", "120g", "Produce", 99, "Bistro Salad"),
    SkuSpec("p_cucumber", "Whole Cucumber", "1 each", "Produce", 89, "Cucumber"),
    SkuSpec("p_spring_onions", "Spring Onions", "100g", "Produce", 65),
    SkuSpec("p_fresh_coriander", "Fresh Coriander", "30g", "Produce", 65, "Coriander"),
    SkuSpec("p_lemons", "Unwaxed Lemons", "4 pack", "Produce", 99, "Lemons"),
    SkuSpec("p_bananas", "Fairtrade Bananas", "5 pack", "Produce", 78, "Bananas 5"),
    SkuSpec("p_apples", "Gala Apples", "6 pack", "Produce", 149),
    SkuSpec("p_easy_peelers", "Easy Peelers Net", "600g", "Produce", 139, "Easy Peelers"),
    SkuSpec("p_stir_fry_veg", "Crunchy Stir Fry Mix", "320g", "Produce", 109, "Stir Fry"),
    # Bakery (10)
    SkuSpec("b_wholemeal_loaf", "Wholemeal Toastie Loaf", "800g", "Bakery", 75, "Wholemeal Bread 800g"),
    SkuSpec("b_sourdough", "White Sourdough Boule", "500g", "Bakery", 169, "Sourdough"),
    SkuSpec("b_tortilla_wraps", "Plain Tortilla Wraps", "8 pack", "Bakery", 99, "Tortilla Wraps 8"),
    SkuSpec("b_naan", "Garlic & Coriander Naan", "2 pack", "Bakery", 99, "Garlic Coriander Naan"),
    SkuSpec("b_plain_naan", "Plain Flame-Baked Naan", "2 pack", "Bakery", 95, "Plain Naan"),
    SkuSpec("b_brioche_buns", "Brioche Burger Buns", "4 pack", "Bakery", 119),
    SkuSpec("b_pitta", "Wholemeal Pitta Breads", "6 pack", "Bakery", 69, "Wholemeal Pitta"),
    SkuSpec("b_crumpets", "British Crumpets", "6 pack", "Bakery", 45, "Crumpets 6"),
    SkuSpec("b_bagels", "Plain New York Bagels", "5 pack", "Bakery", 109, "Plain Bagels"),
    SkuSpec("b_garlic_baguette", "Garlic & Herb Baguette", "170g", "Bakery", 39, "Garlic Baguette"),
    # Meat & Fish (14)
    SkuSpec("m_chicken_breast", "British Chicken Breast Fillets", "650g", "Meat & Fish", 449, "Chicken Breast Fillets 650g"),
    SkuSpec("m_chicken_thighs", "Boneless Chicken Thighs", "500g", "Meat & Fish", 349, "Chicken Thigh Fillets"),
    SkuSpec("m_beef_mince", "5% Fat Beef Mince", "500g", "Meat & Fish", 369, "5% Beef Mince 500g"),
    SkuSpec("m_pork_sausages", "British Pork Sausages", "454g (8 pack)", "Meat & Fish", 219, "Pork Sausages 8"),
    SkuSpec("m_turkey_mince", "Lean Turkey Mince", "500g", "Meat & Fish", 349, "Turkey Mince"),
    SkuSpec("m_bacon_lardons", "Smoked Bacon Lardons", "200g", "Meat & Fish", 169, "Smoked Bacon Lardons"),
    SkuSpec("m_chorizo", "Spanish Chorizo Ring", "225g", "Meat & Fish", 219, "Chorizo Ring"),
    SkuSpec("m_salmon_fillets", "Scottish Salmon Fillets", "240g (2 pack)", "Meat & Fish", 399, "Scottish Salmon Fillets 240g"),
    SkuSpec("m_king_prawns", "Cooked King Prawns", "180g", "Meat & Fish", 279, "Cooked King Prawns"),
    SkuSpec("m_chicken_goujons", "Southern Fried Chicken Goujons", "270g", "Meat & Fish", 249, "Southern Fried Chicken Goujons"),
    SkuSpec("m_beef_burgers", "Quarter Pounder Beef Burgers", "454g (4 pack)", "Meat & Fish", 329, "Quarter Pounder Beef Burgers"),
    SkuSpec("m_ham_slices", "Wiltshire Cured Ham", "120g", "Meat & Fish", 179, "Wiltshire Cured Ham"),
    SkuSpec("m_tofu", "Extra Firm Plain Tofu", "280g", "Meat & Fish", 129, "Plain Tofu"),
    SkuSpec("m_veggie_sausages", "Plant Menu Veggie Sausages", "300g (6 pack)", "Meat & Fish", 179, "Plant Menu Sausages"),
    # Chilled (15)
    SkuSpec("c_cheddar", "Mature British Cheddar", "400g", "Chilled", 269, "Mature Cheddar 400g"),
    SkuSpec("c_halloumi", "Cypriot Halloumi", "225g", "Chilled", 219, "Halloumi 225g"),
    SkuSpec("c_greek_yogurt", "0% Fat Greek Style Yogurt", "500g", "Chilled", 119, "Greek Style Yogurt 500g"),
    SkuSpec("c_semi_milk", "British Semi-Skimmed Milk", "2.27L (4 pint)", "Chilled", 145, "British Semi Skimmed Milk 4 pint"),
    SkuSpec("c_oat_milk", "Barista Oat Drink", "1L", "Chilled", 119, "Oat Drink 1L"),
    SkuSpec("c_butter", "British Salted Butter", "250g", "Chilled", 179, "Salted Butter 250g"),
    SkuSpec("c_creme_fraiche", "Reduced Fat Crème Fraîche", "300ml", "Chilled", 109, "Creme Fraiche 300ml"),
    SkuSpec("c_soured_cream", "British Soured Cream", "300ml", "Chilled", 95, "Soured Cream 300ml"),
    SkuSpec("c_eggs", "Free Range Medium Eggs", "6 pack", "Chilled", 149, "Free Range Medium Eggs 6"),
    SkuSpec("c_mozzarella", "Italian Mozzarella Ball", "125g", "Chilled", 69, "Mozzarella 125g"),
    SkuSpec("c_parmesan", "Grated Italian Hard Cheese", "100g", "Chilled", 149, "Grated Hard Cheese"),
    SkuSpec("c_houmous", "Classic Houmous", "200g", "Chilled", 99, "Houmous 200g"),
    SkuSpec("c_fresh_soup", "Tomato & Basil Fresh Soup", "600g", "Chilled", 149, "Tomato Basil Soup 600g"),
    SkuSpec("c_gnocchi", "Fresh Potato Gnocchi", "500g", "Chilled", 99, "Potato Gnocchi 500g"),
    SkuSpec("c_katsu_sauce", "Katsu Curry Cooking Sauce", "350g", "Chilled", 109, "Katsu Curry Sauce"),
    # Cupboard (24)
    SkuSpec("cp_penne", "Italian Penne Pasta", "500g", "Cupboard", 41, "Penne Pasta 500g"),
    SkuSpec("cp_spaghetti", "Italian Spaghetti", "500g", "Cupboard", 41, "Spaghetti 500g"),
    SkuSpec("cp_basmati", "Basmati Rice", "1kg", "Cupboard", 145, "Basmati Rice 1kg"),
    SkuSpec("cp_micro_rice", "Microwave Golden Vegetable Rice", "250g", "Cupboard", 49, "Golden Vegetable Rice 250g"),
    SkuSpec("cp_egg_noodles", "Medium Egg Noodles", "250g", "Cupboard", 85, "Egg Noodles"),
    SkuSpec("cp_chopped_toms", "Chopped Tomatoes", "400g", "Cupboard", 39, "Chopped Tomatoes 400g"),
    SkuSpec("cp_passata", "Italian Sieved Passata", "500g", "Cupboard", 59, "Passata 500g"),
    SkuSpec("cp_green_pesto", "Green Basil Pesto", "190g", "Cupboard", 99, "Green Pesto 190g"),
    SkuSpec("cp_red_pesto", "Sun-Dried Tomato Pesto", "190g", "Cupboard", 99, "Red Pesto 190g"),
    SkuSpec("cp_tikka_sauce", "Tikka Masala Sauce Jar", "500g", "Cupboard", 99, "Tikka Masala Sauce 500g"),
    SkuSpec("cp_coconut_milk", "Light Coconut Milk", "400ml", "Cupboard", 79, "Coconut Milk 400ml"),
    SkuSpec("cp_kidney_beans", "Red Kidney Beans in Water", "400g", "Cupboard", 49, "Red Kidney Beans 400g"),
    SkuSpec("cp_chickpeas", "Chickpeas in Water", "400g", "Cupboard", 49, "Chickpeas 400g"),
    SkuSpec("cp_baked_beans", "Baked Beans in Tomato Sauce", "410g", "Cupboard", 42, "Baked Beans 410g"),
    SkuSpec("cp_tuna", "Tuna Chunks in Spring Water", "4 x 145g", "Cupboard", 279, "Tuna Chunks Spring Water 4"),
    SkuSpec("cp_sweetcorn", "Supersweet Sweetcorn Tin", "325g", "Cupboard", 59, "Sweetcorn 325g"),
    SkuSpec("cp_mayo", "Real Mayonnaise", "500ml", "Cupboard", 109, "Mayonnaise 500ml"),
    SkuSpec("cp_olive_oil", "Olive Oil", "750ml", "Cupboard", 449, "Olive Oil 750ml"),
    SkuSpec("cp_soy_sauce", "Dark Soy Sauce", "150ml", "Cupboard", 69, "Dark Soy Sauce 150ml"),
    SkuSpec("cp_honey", "Clear Blossom Honey", "340g", "Cupboard", 149, "Clear Honey 340g"),
    SkuSpec("cp_fajita_kit", "Smoky BBQ Fajita Seasoning", "35g", "Cupboard", 59, "Fajita Seasoning"),
    SkuSpec("cp_oats", "Scottish Porridge Oats", "1kg", "Cupboard", 90, "Porridge Oats 1kg"),
    SkuSpec("cp_olives", "Pitted Green Olives", "165g", "Cupboard", 119, "Pitted Green Olives"),
    SkuSpec("cp_spices_salt", "Seasoning & Spice Staples", "100g", "Cupboard", 89, "Ground Paprika"),
    # Snacks (10)
    SkuSpec("s_crisps", "Ready Salted Ridged Crisps", "6 pack", "Snacks", 135, "Ready Salted Crisps 6"),
    SkuSpec("s_rice_cakes", "Salted Caramel Rice Cakes", "135g", "Snacks", 89, "Salted Caramel Rice Cakes"),
    SkuSpec("s_dark_choc", "Moser Roth 70% Dark Chocolate", "125g (5 bars)", "Snacks", 149, "Moser Roth Dark Chocolate 70%"),
    SkuSpec("s_oat_bars", "Protein Peanut & Choc Bars", "4 pack", "Snacks", 169, "Protein Peanut Chocolate Bars"),
    SkuSpec("s_popcorn", "Sweet & Salty Popcorn", "6 pack", "Snacks", 119, "Sweet Salty Popcorn 6"),
    SkuSpec("s_pretzels", "Salted Pretzel Thins", "150g", "Snacks", 99, "Pretzel Thins"),
    SkuSpec("s_digestives", "Milk Chocolate Digestives", "300g", "Snacks", 79, "Milk Chocolate Digestives 300g"),
    SkuSpec("s_mixed_nuts", "Roasted Salted Cashews", "150g", "Snacks", 189, "Roasted Salted Cashews"),
    SkuSpec("s_cheese_twists", "Cheddar Cheese Straws", "125g", "Snacks", 115, "Cheese Twists"),
    SkuSpec("s_jammie_wheels", "Jammie Wheels Biscuits", "140g", "Snacks", 55, "Jammie Wheels"),
    # Drinks (6)
    SkuSpec("d_tea_bags", "Gold Label Tea Bags", "80 pack", "Drinks", 159, "Gold Label Tea Bags 80"),
    SkuSpec("d_coffee", "Alcafé Rich Roast Instant Coffee", "200g", "Drinks", 219, "Rich Roast Instant Coffee 200g"),
    SkuSpec("d_orange_squash", "Double Strength Orange Squash", "1.5L", "Drinks", 109, "Orange Squash 1.5L"),
    SkuSpec("d_sparkling_water", "Sparkling Scottish Water", "4 x 1L", "Drinks", 149, "Sparkling Water 4"),
    SkuSpec("d_cola_zero", "Vive ZX Zero Sugar Cola", "6 x 330ml", "Drinks", 199, "Vive Zero Sugar Cola"),
    SkuSpec("d_apple_juice", "100% Pressed Apple Juice", "1L", "Drinks", 125, "Apple Juice 1L"),
    # Frozen (8)
    SkuSpec("f_peas", "Garden Peas", "900g", "Frozen", 99, "Frozen Garden Peas 900g"),
    SkuSpec("f_sweetcorn", "Supersweet Frozen Sweetcorn", "900g", "Frozen", 109, "Frozen Sweetcorn 900g"),
    SkuSpec("f_chicken_strips", "Crispy Breaded Chicken Strips", "450g", "Frozen", 269, "Chicken Strips 450g"),
    SkuSpec("f_fish_fingers", "Omega-3 Cod Fish Fingers", "10 pack", "Frozen", 249, "Cod Fish Fingers 10"),
    SkuSpec("f_oven_chips", "Skin-On Fries", "1kg", "Frozen", 169, "Skin On Fries"),
    SkuSpec("f_mixed_veg", "Steam Bag Mixed Vegetables", "640g (4 bags)", "Frozen", 139, "Steam Bags Vegetables"),
    SkuSpec("f_berries", "Mixed Summer Fruits", "500g", "Frozen", 219, "Frozen Summer Fruits 500g"),
    SkuSpec("f_meatballs", "Swedish Style Beef Meatballs", "480g", "Frozen", 249, "Frozen Beef Meatballs"),
)

CATALOGUE_BY_SKU = {spec.sku: spec for spec in CATALOGUE}
EXPECTED_ITEM_KEYS = {"sku", "pricePence", "packSizeDisplay", "isSuperSix", "inStock"}

NON_GROCERY_SLUGS = ("specialbuys", "health-beauty", "home-essentials", "pet-care", "baby-toddler", "alcohol")

AISLE_EXPECTED_SLUGS: dict[str, tuple[str, ...]] = {
    "Produce": ("fresh-food", "fruit", "vegetables", "salad"),
    "Bakery": ("bakery", "bread", "wraps", "chilled-food"),
    "Meat & Fish": ("fresh-food", "chilled-food", "meat", "fish", "poultry", "vegetarian", "vegan", "plant"),
    "Chilled": ("chilled-food", "dairy", "cheese", "milk", "yogurt", "eggs", "fresh-food", "bakery"),
    "Cupboard": ("food-cupboard", "tins", "pasta", "rice", "sauces", "cooking", "cereals"),
    "Snacks": ("food-cupboard", "crisps", "snacks", "biscuits", "chocolate", "confectionery", "nuts"),
    "Drinks": ("drinks", "tea", "coffee", "juice", "squash", "water", "soft-drinks"),
    "Frozen": ("frozen-food",),
}

STOPWORDS = {
    "british", "italian", "spanish", "scottish", "cypriot", "fresh", "plain",
    "classic", "real", "style", "extra", "super", "mix", "bag", "jar", "tin",
    "net", "head", "whole", "pack", "each", "with", "and", "the", "for", "fat",
    "reduced", "light", "in", "water",
}


def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def is_valid_price(pence: Any) -> bool:
    return isinstance(pence, int) and not isinstance(pence, bool) and MIN_PRICE_PENCE <= pence <= MAX_PRICE_PENCE


def parse_gbp_to_pence(value: Any) -> int | None:
    """Convert numeric pence, decimal GBP, or strings like '£4.29' / '79p' to integer pence."""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value if is_valid_price(value) else None
    if isinstance(value, float):
        pence = int(round(value * 100)) if value < 100 else int(round(value))
        return pence if is_valid_price(pence) else None
    if isinstance(value, str):
        cleaned = value.strip().lower().replace(",", "")
        m_pounds = re.search(r"£\s*(\d+(?:\.\d{1,2})?)", cleaned)
        if m_pounds:
            pence = int(round(float(m_pounds.group(1)) * 100))
            return pence if is_valid_price(pence) else None
        m_pence = re.fullmatch(r"(\d+)\s*p", cleaned)
        if m_pence:
            pence = int(m_pence.group(1))
            return pence if is_valid_price(pence) else None
        if re.fullmatch(r"\d+\.\d{1,2}", cleaned):
            pence = int(round(float(cleaned) * 100))
            return pence if is_valid_price(pence) else None
        if re.fullmatch(r"\d+", cleaned):
            pence = int(cleaned)
            return pence if is_valid_price(pence) else None
    return None


def parse_quantity(size_text: str) -> tuple[str, float] | None:
    """Normalise pack size string into ('g'|'ml'|'count', amount)."""
    s = size_text.lower().replace(",", "")
    # Multipack e.g. '4 x 145g', '6 x 330ml', '4 x 1L'
    m = re.search(r"(\d+)\s*[x×]\s*(\d+(?:\.\d+)?)\s*(kg|g|ml|l)\b", s)
    if m:
        cnt, val, unit = int(m.group(1)), float(m.group(2)), m.group(3)
        if unit == "kg":
            return ("g", cnt * val * 1000.0)
        if unit == "g":
            return ("g", cnt * val)
        if unit == "l":
            return ("ml", cnt * val * 1000.0)
        return ("ml", cnt * val)
    # Standard weight / volume
    m = re.search(r"(\d+(?:\.\d+)?)\s*(kg|g|ml|l|cl)\b", s)
    if m:
        val, unit = float(m.group(1)), m.group(2)
        if unit == "kg":
            return ("g", val * 1000.0)
        if unit == "g":
            return ("g", val)
        if unit == "l":
            return ("ml", val * 1000.0)
        if unit == "cl":
            return ("ml", val * 10.0)
        return ("ml", val)
    # Pints
    m = re.search(r"(\d+(?:\.\d+)?)\s*pints?\b", s)
    if m:
        return ("ml", float(m.group(1)) * 568.26)
    # Count ('6 pack', '4 each', '10 pack', '80 pack')
    m = re.search(r"(\d+)\s*(?:pack|each|pk|bars|bags|tea\s*bags|eggs)?\b", s)
    if m:
        return ("count", float(m.group(1)))
    return None


def load_previous_prices(path: Path) -> dict[str, dict[str, Any]]:
    """Load previous valid items keyed by SKU for zero-breakage fallback."""
    if not path.exists():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        items = raw.get("items", [])
        out: dict[str, dict[str, Any]] = {}
        for item in items:
            if not isinstance(item, dict):
                continue
            sku = item.get("sku")
            pence = item.get("pricePence")
            pack = item.get("packSizeDisplay")
            if sku in CATALOGUE_BY_SKU and is_valid_price(pence) and isinstance(pack, str) and pack.strip():
                out[sku] = {
                    "sku": sku,
                    "pricePence": pence,
                    "packSizeDisplay": pack.strip(),
                    "isSuperSix": bool(item.get("isSuperSix", False)),
                    "inStock": bool(item.get("inStock", True)),
                }
        return out
    except Exception as exc:
        print(f"[warn] Could not parse existing {path}: {exc}", file=sys.stderr)
        return {}


def polite_get_json(url: str) -> tuple[int, dict[str, Any] | None]:
    """Single polite GET request; never attempts to defeat WAF/anti-bot walls."""
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": USER_AGENT,
            "Accept": "application/json",
            "Accept-Language": "en-GB,en;q=0.9",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT_SECONDS) as resp:
            body = resp.read().decode("utf-8", errors="replace")
            return resp.status, json.loads(body)
    except urllib.error.HTTPError as exc:
        return exc.code, None
    except Exception:
        return 0, None


def fetch_super_six_skus() -> set[str]:
    """Fetch ALDI UK's current Super 6 produce/meat promo product SKUs."""
    url = (
        f"{ALDI_SEARCH_BASE}?currency=GBP&serviceType=walk-in"
        f"&q=super%206&limit={ALDI_ALLOWED_LIMIT}&offset=0&getNotForSaleProducts=0"
    )
    status, payload = polite_get_json(url)
    if status != 200 or not isinstance(payload, dict):
        return set()

    super_six: set[str] = set()
    fresh_seen = 0
    for product in payload.get("data") or []:
        cats = " ".join(str(c.get("urlSlugText") or "") for c in (product.get("categories") or [])).lower()
        if "fresh-food" not in cats and "meat" not in cats:
            continue
        pr = product.get("price") or {}
        has_discount = bool(pr.get("wasPriceDisplay") or pr.get("savingsDisplay"))
        fresh_seen += 1
        if has_discount or fresh_seen <= 6:
            aldi_sku = str(product.get("sku") or "")
            if aldi_sku:
                super_six.add(aldi_sku)
    return super_six


def tokenise(text: str) -> set[str]:
    words = set(re.findall(r"[a-z0-9]+", text.lower()))
    return {w for w in words if len(w) > 1 and w not in STOPWORDS}


def extract_aldi_candidate(
    products: list[dict[str, Any]],
    spec: SkuSpec,
    super_six_skus: set[str],
) -> dict[str, Any] | None:
    """Score ALDI UK search candidates by title, aisle, pack size, and price sanity."""
    if not products:
        return None

    target_tokens = tokenise(spec.name) or set(re.findall(r"[a-z0-9]+", spec.name.lower()))
    target_qty = parse_quantity(spec.pack_size)
    expected_slugs = AISLE_EXPECTED_SLUGS.get(spec.aisle, ())

    best_score = -999.0
    best_item: dict[str, Any] | None = None

    for product in products:
        title = str(product.get("name") or "").strip()
        if not title:
            continue
        brand = str(product.get("brandName") or "").strip()
        combined_title = f"{brand} {title}".strip()
        title_lower = combined_title.lower()

        price_obj = product.get("price") or {}
        pence = (
            parse_gbp_to_pence(price_obj.get("amount"))
            or parse_gbp_to_pence(price_obj.get("amountRelevantDisplay"))
            if isinstance(price_obj, dict)
            else parse_gbp_to_pence(price_obj)
        )
        if not is_valid_price(pence):
            continue

        # Hard sanity guard against wrong multipack/bulk/unrelated hits
        if pence < int(spec.baseline_pence * 0.30) or pence > int(spec.baseline_pence * 2.60):
            continue

        cats_slugs = " ".join(str(c.get("urlSlugText") or "") for c in (product.get("categories") or [])).lower()

        # Skip clearly non-grocery products (Specialbuys, beauty, laundry, pet, alcohol)
        if any(bad in cats_slugs for bad in NON_GROCERY_SLUGS):
            continue

        # Enforce Frozen vs Non-Frozen separation
        is_frozen_cat = "frozen-food" in cats_slugs or "frozen" in title_lower
        if spec.aisle == "Frozen" and not is_frozen_cat:
            continue
        if spec.aisle in {"Produce", "Meat & Fish", "Chilled", "Bakery"} and "frozen-food" in cats_slugs:
            continue

        # Avoid UHT milk when matching chilled semi-skimmed milk
        if spec.sku == "c_semi_milk" and "uht" in title_lower:
            continue

        # Avoid plant/vegan substitutes for meat SKUs (except tofu & veggie sausages)
        if spec.aisle == "Meat & Fish" and spec.sku not in {"m_tofu", "m_veggie_sausages"}:
            if any(w in title_lower for w in ("vegan", "meat free", "plant menu", "vegetarian")):
                continue

        cand_tokens = tokenise(combined_title)
        overlap = len(target_tokens & cand_tokens) / max(len(target_tokens), 1)
        if overlap < 0.34:
            continue

        score = overlap * 5.0

        # Aisle alignment bonus
        if any(slug in cats_slugs for slug in expected_slugs):
            score += 2.0

        # Pack-size match bonus
        selling_size = str(product.get("sellingSize") or "").strip()
        cand_qty = parse_quantity(selling_size) if selling_size else None
        if target_qty and cand_qty and target_qty[0] == cand_qty[0] and target_qty[1] > 0:
            ratio = cand_qty[1] / target_qty[1]
            if 0.85 <= ratio <= 1.15:
                score += 3.0
            elif 0.65 <= ratio <= 1.35:
                score += 1.0
            else:
                score -= 1.5

        # Gentle proximity bonus toward baseline price
        price_ratio = abs(pence - spec.baseline_pence) / max(spec.baseline_pence, 1)
        score -= min(price_ratio, 1.5)

        # Prefer active (non-discontinued) items
        if product.get("discontinued"):
            score -= 2.0

        if score > best_score:
            best_score = score
            best_item = product

    if best_item is None or best_score < 2.2:
        return None

    price_obj = best_item.get("price") or {}
    pence = (
        parse_gbp_to_pence(price_obj.get("amount"))
        or parse_gbp_to_pence(price_obj.get("amountRelevantDisplay"))
    )
    if not is_valid_price(pence):
        return None

    aldi_sku = str(best_item.get("sku") or "")
    has_discount = bool(price_obj.get("wasPriceDisplay") and price_obj.get("savingsDisplay"))
    is_super_six = spec.aisle in {"Produce", "Meat & Fish"} and (
        aldi_sku in super_six_skus or has_discount
    )
    # On ALDI UK walk-in catalogue, `notForSale` means not sold online; `discontinued` marks out-of-stock.
    in_stock = not bool(best_item.get("discontinued", False))

    return {
        "sku": spec.sku,
        "pricePence": pence,
        "packSizeDisplay": spec.pack_size,
        "isSuperSix": is_super_six,
        "inStock": in_stock,
    }


def fetch_from_aldi_endpoint() -> tuple[dict[str, dict[str, Any]], str]:
    """
    Politely query ALDI UK's public v3 product-search JSON endpoint.
    Stops immediately if Akamai Bot Manager returns HTTP 403/429.
    """
    probe_url = (
        f"{ALDI_SEARCH_BASE}?currency=GBP&serviceType=walk-in"
        f"&q=milk&limit={ALDI_ALLOWED_LIMIT}&offset=0&getNotForSaleProducts=0"
    )
    status, _ = polite_get_json(probe_url)
    if status in (403, 429):
        return {}, f"blocked_http_{status}"
    if status != 200:
        return {}, f"unavailable_http_{status}"

    super_six_skus = fetch_super_six_skus()
    print(f"[info] Detected {len(super_six_skus)} live ALDI UK Super 6 promo SKUs")

    updates: dict[str, dict[str, Any]] = {}
    for spec in CATALOGUE:
        time.sleep(REQUEST_DELAY_SECONDS)
        query = spec.search_query or spec.name
        q = urllib.parse.quote(query)
        url = (
            f"{ALDI_SEARCH_BASE}?currency=GBP&serviceType=walk-in"
            f"&q={q}&limit={ALDI_ALLOWED_LIMIT}&offset=0&getNotForSaleProducts=0"
        )
        code, payload = polite_get_json(url)
        if code in (403, 429):
            return updates, f"rate_limited_after_{len(updates)}_items_http_{code}"
        if code != 200 or not isinstance(payload, dict):
            continue
        products = payload.get("data") or []
        if isinstance(products, list):
            matched = extract_aldi_candidate(products, spec, super_six_skus)
            if matched:
                updates[spec.sku] = matched

    return updates, f"ok_{len(updates)}_matched"


def validate_payload(payload: dict[str, Any]) -> None:
    """Strictly validate output JSON schema before writing."""
    if not isinstance(payload, dict):
        raise ValueError("Payload must be a JSON object")
    if payload.get("version") != SCHEMA_VERSION:
        raise ValueError(f"version must be {SCHEMA_VERSION}")
    if payload.get("cadence") != CADENCE:
        raise ValueError(f"cadence must be '{CADENCE}'")
    updated_at = payload.get("updatedAtIso")
    if not isinstance(updated_at, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", updated_at):
        raise ValueError(f"updatedAtIso must be ISO-8601 UTC (got {updated_at!r})")

    items = payload.get("items")
    if not isinstance(items, list):
        raise ValueError("items must be a list")
    if len(items) != len(CATALOGUE):
        raise ValueError(f"Expected {len(CATALOGUE)} items, got {len(items)}")

    seen: set[str] = set()
    for idx, item in enumerate(items):
        if not isinstance(item, dict):
            raise ValueError(f"items[{idx}] is not an object")
        if set(item.keys()) != EXPECTED_ITEM_KEYS:
            raise ValueError(f"items[{idx}] keys mismatch: {set(item.keys())}")
        sku = item["sku"]
        if sku not in CATALOGUE_BY_SKU:
            raise ValueError(f"Unknown SKU: {sku}")
        if sku in seen:
            raise ValueError(f"Duplicate SKU: {sku}")
        seen.add(sku)
        if not is_valid_price(item["pricePence"]):
            raise ValueError(f"Invalid pricePence for {sku}: {item['pricePence']!r}")
        if not isinstance(item["packSizeDisplay"], str) or not item["packSizeDisplay"].strip():
            raise ValueError(f"Invalid packSizeDisplay for {sku}")
        if not isinstance(item["isSuperSix"], bool):
            raise ValueError(f"isSuperSix must be boolean for {sku}")
        if not isinstance(item["inStock"], bool):
            raise ValueError(f"inStock must be boolean for {sku}")

    missing = set(CATALOGUE_BY_SKU.keys()) - seen
    if missing:
        raise ValueError(f"Missing SKUs: {sorted(missing)}")


def build_payload(
    previous: dict[str, dict[str, Any]],
    live_updates: dict[str, dict[str, Any]],
) -> tuple[dict[str, Any], dict[str, int]]:
    stats = {"live_updated": 0, "preserved_previous": 0, "baseline_fallback": 0, "super_six": 0}
    items: list[dict[str, Any]] = []

    for spec in CATALOGUE:
        if spec.sku in live_updates:
            item = live_updates[spec.sku]
            stats["live_updated"] += 1
        elif spec.sku in previous:
            item = previous[spec.sku]
            stats["preserved_previous"] += 1
        else:
            item = {
                "sku": spec.sku,
                "pricePence": spec.baseline_pence,
                "packSizeDisplay": spec.pack_size,
                "isSuperSix": False,
                "inStock": True,
            }
            stats["baseline_fallback"] += 1

        if item["isSuperSix"]:
            stats["super_six"] += 1
        items.append(item)

    payload = {
        "version": SCHEMA_VERSION,
        "cadence": CADENCE,
        "updatedAtIso": utc_now_iso(),
        "items": items,
    }
    validate_payload(payload)
    return payload, stats


def main() -> int:
    parser = argparse.ArgumentParser(description="Monthly ALDI UK price updater for TrolleyPop")
    parser.add_argument("--output", default="aldi-uk-prices.json", help="Path to output JSON file")
    parser.add_argument("--validate-only", action="store_true", help="Validate existing JSON and exit")
    parser.add_argument("--skip-network", action="store_true", help="Skip network fetches (use previous/baseline)")
    parser.add_argument("--force", action="store_true", help="Write file even if item values did not change")
    args = parser.parse_args()

    out_path = Path(args.output)

    if args.validate_only:
        data = json.loads(out_path.read_text(encoding="utf-8"))
        validate_payload(data)
        print(f"[ok] Validated {out_path} ({len(data['items'])} SKUs, updatedAtIso={data['updatedAtIso']})")
        return 0

    previous = load_previous_prices(out_path)
    live_updates: dict[str, dict[str, Any]] = {}
    source_status = "skipped_network"

    if not args.skip_network:
        live_updates, source_status = fetch_from_aldi_endpoint()
        print(f"[info] Live ALDI UK v3 API status: {source_status}")

    payload, stats = build_payload(previous, live_updates)

    previous_items_list = [previous[s.sku] for s in CATALOGUE] if len(previous) == len(CATALOGUE) else None
    items_changed = previous_items_list != payload["items"]

    if not out_path.exists() or items_changed or args.force:
        tmp_path = out_path.with_suffix(".json.tmp")
        encoded = json.dumps(payload, indent=2, ensure_ascii=False) + "\n"
        tmp_path.write_text(encoded, encoding="utf-8")
        validate_payload(json.loads(tmp_path.read_text(encoding="utf-8")))
        tmp_path.replace(out_path)
        print(
            f"[ok] Wrote {out_path} ({len(payload['items'])} SKUs | "
            f"live={stats['live_updated']}, preserved={stats['preserved_previous']}, "
            f"baseline={stats['baseline_fallback']}, superSix={stats['super_six']})"
        )
    else:
        print(
            f"[ok] No price changes detected across all {len(payload['items'])} SKUs; "
            f"leaving {out_path} unchanged."
        )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
