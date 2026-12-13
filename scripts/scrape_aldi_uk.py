#!/usr/bin/env python3
"""
Self-healing monthly ALDI England food & soft-drinks price scraper for TrolleyPop.

Publishes TWO strictly validated JSON feeds from ALDI UK (`aldi.co.uk`, GBP £ only):
  1. `aldi-uk-prices.json` — exact 118 curated TrolleyPop SKUs (version 1 schema)
     for immediate in-app sync with live Super 6 flags.
  2. `aldi-england-full-catalog.json` — full ALDI England everyday food & soft-drink
     range across strictly 8 grocery aisles (`PRODUCE`, `BAKERY`, `MEAT_FISH`,
     `CHILLED`, `CUPBOARD`, `SNACKS`, `DRINKS`, `FROZEN`).

Strict compliance & safety rules:
  - England & GBP (£) ONLY: never queries `aldi.ie` or EUR pricing; excludes any
    Scotland-only / Northern Ireland / Republic of Ireland regional lines.
  - Optional `ALDI_STORE_POSTCODE` env var (from GitHub Secret, never hardcoded):
    resolves nearest England ALDI store via postcodes.io + ALDI service-points API
    for local England stock & pricing, falling back cleanly to general England
    `aldi.co.uk` walk-in pricing if lookup is unavailable.
  - Zero Alcohol / Zero Toiletries / Zero Non-Food: hard-excludes ALL alcohol
    (including 0%/low-alcohol beers & wines), toiletries/health/beauty, household &
    cleaning, baby & nappies, pet food/care, tobacco/vapes, flowers/plants, and
    Specialbuys — enforced both during ingestion AND by a post-scrape hard validator.
  - Zero-Breakage Fallback: preserves previous valid prices (or curated baseline)
    for any failed/missing/out-of-range SKU, and writes atomically only when
    actual item data changes (or `--force` / first creation).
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
REGION = "ENGLAND"
MIN_PRICE_PENCE = 10
MAX_PRICE_PENCE = 25000
REQUEST_DELAY_SECONDS = 0.35
HTTP_TIMEOUT_SECONDS = 20

ALDI_SEARCH_BASE = "https://api.aldi.co.uk/v3/product-search"
ALDI_SERVICE_POINTS_BASE = "https://api.aldi.co.uk/v2/service-points"
POSTCODES_IO_BASE = "https://api.postcodes.io/postcodes"
ALDI_PAGE_LIMIT = 60     # Valid values: [12, 16, 24, 30, 32, 48, 60]
ALDI_SEARCH_LIMIT = 24
USER_AGENT = "TrolleyPop-MonthlyPriceSync/2.0 (+https://github.com/Veqtr0/trolleypop-aldi-prices)"

ALLOWED_AISLES = frozenset({
    "PRODUCE",
    "BAKERY",
    "MEAT_FISH",
    "CHILLED",
    "CUPBOARD",
    "SNACKS",
    "DRINKS",
    "FROZEN",
})

# Strictly approved ALDI UK everyday food & soft-drink category keys -> TrolleyPop aisle
# Alcohol (1588161416978055, incl. No & Low Alcohol), Health & Beauty (1588161416978058),
# Home Essentials (1588161416978059), Baby & Toddler (1588161416978057),
# Pet Care (1588161416978060), and SpecialBuys (1588161416584096) are NEVER queried.
CATEGORY_FETCH_PLAN: tuple[tuple[str, str], ...] = (
    # PRODUCE
    ("1588161416978050001", "PRODUCE"),  # Fruit
    ("1588161416978050002", "PRODUCE"),  # Vegetables
    ("1588161416978050003", "PRODUCE"),  # Stir Fry Vegetables, Sauce & Noodles
    # BAKERY
    ("1588161416978049", "BAKERY"),      # Bakery
    # MEAT_FISH
    ("1588161416978050004", "MEAT_FISH"),  # Poultry
    ("1588161416978050005", "MEAT_FISH"),  # Beef
    ("1588161416978050006", "MEAT_FISH"),  # Pork & Gammon
    ("1588161416978050007", "MEAT_FISH"),  # Bacon & Sausages
    ("1588161416978050008", "MEAT_FISH"),  # Lamb
    ("1588161416978050009", "MEAT_FISH"),  # Game & Venison
    ("1588161416978050010", "MEAT_FISH"),  # Black Pudding & Stuffing
    ("1588161416978050011", "MEAT_FISH"),  # Fish
    ("1588161416978050012", "MEAT_FISH"),  # Seafood & Prawns
    ("1588161416978050013", "MEAT_FISH"),  # Breaded Fish & Fishcakes
    ("1588161421695436", "MEAT_FISH"),     # Meat Substitutes
    # CHILLED
    ("1588161416978051", "CHILLED"),       # Chilled Food
    # SNACKS
    ("1588161416978053001", "SNACKS"),     # Biscuits & Crackers
    ("1588161416978053003", "SNACKS"),     # Chocolate & Sweets
    ("1588161416978053004", "SNACKS"),     # Crisps & Snacks
    ("1588161416978053009", "SNACKS"),     # Seeds, Nuts & Dried Fruits
    # CUPBOARD
    ("1588161416978053002", "CUPBOARD"),   # Cereals & Snack Bars
    ("1588161416978053005", "CUPBOARD"),   # Desserts
    ("1588161416978053006", "CUPBOARD"),   # Jams, Spreads & Syrups
    ("1588161416978053007", "CUPBOARD"),   # Herbs & Spices
    ("1588161416978053008", "CUPBOARD"),   # Rice, Pasta & Noodles
    ("1588161416978053010", "CUPBOARD"),   # Sauces, Oils & Dressings
    ("1588161416978053011", "CUPBOARD"),   # Sugar & Home Baking
    ("1588161416978053012", "CUPBOARD"),   # Tins, Cans & Packets
    # DRINKS (soft drinks, water, squash, juice, tea, coffee, milk alternatives ONLY)
    ("1588161416978054001", "DRINKS"),     # Tea
    ("1588161416978054002", "DRINKS"),     # Coffee
    ("1588161416978054003", "DRINKS"),     # Hot Chocolate & Malted Drinks
    ("1588161416978054004", "DRINKS"),     # Soft Drinks & Juices
    ("1588161416978054005", "DRINKS"),     # Water
    ("1588161416978054006", "DRINKS"),     # Tonic & Mixers
    ("1588161421881163001", "DRINKS"),     # Plant Based Drinks
    # FROZEN
    ("1588161416978056", "FROZEN"),        # Frozen Food
)

EXCLUDED_CATEGORY_IDS = frozenset({
    "1588161416978055",     # Alcohol
    "1588161416978055008",  # No & Low Alcohol
    "1588161416978058",     # Health & Beauty
    "1588161416978059",     # Home Essentials
    "1588161416978057",     # Baby & Toddler
    "1588161416978060",     # Pet Care
    "1588161416584096",     # SpecialBuys
    "1588161427774126",     # Christmas & New Year seasonal gifting/booze promos
})

EXCLUDED_CATEGORY_SLUGS = (
    "alcohol",
    "beers-ciders",
    "spirits",
    "wine",
    "prosecco",
    "champagne",
    "no-low-alcohol",
    "health-beauty",
    "home-essentials",
    "baby-toddler",
    "pet-care",
    "specialbuys",
    "flowers",
    "plants",
    "household",
    "cleaning",
    "laundry",
    "tobacco",
)

# Regional non-England store exclusion phrases (never blocks England-sold products like "Scottish Salmon")
NON_ENGLAND_REGION_RE = re.compile(
    r"\b("
    r"scotland\s+only|scottish\s+stores|only\s+in\s+scotland|available\s+in\s+scotland|"
    r"not\s+available\s+in\s+england|northern\s+ireland|republic\s+of\s+ireland|"
    r"irish\s+stores|ireland\s+only|aldi\.ie"
    r")\b",
    re.IGNORECASE,
)

# Strictly banned alcohol & 0%/low-alcohol beverage terms
ALCOHOL_RE = re.compile(
    r"\b("
    r"alcohol|alcoholic|non[\s\-]?alcoholic|alcohol[\s\-]?free|zero\s+alcohol|low\s+alcohol|"
    r"0\.0%|0\.5%|abv|"
    r"beer|beers|lager|pilsner|pale\s+ale|ipa|stout|bitter|shandy|cider|perry|"
    r"prosecco|champagne|cava|sparkling\s+wine|red\s+wine|white\s+wine|ros[eé]\s+wine|"
    r"mulled\s+wine|port\s+wine|sherry|vermouth|aperitif|spritz|buck'?s\s+fizz|mimosa|"
    r"merlot|shiraz|cabernet|chardonnay|sauvignon|pinot\s+grigio|pinot\s+noir|malbec|rioja|riesling|"
    r"vodka|gin|rum|whisky|whiskey|bourbon|scotch|brandy|cognac|tequila|mezcal|liqueur|"
    r"amaretto|baileys|ballycastle|irish\s+cream|pre[\s\-]?mixed|g\s*&\s*t|gin\s+and\s+tonic|"
    r"rum\s+and\s+cola|vodka\s+and\s+lime|mojito|cosmopolitan|pina\s+colada|espresso\s+martini|"
    r"margarita\s+can|pimms|austin'?s\s+summer"
    r")\b",
    re.IGNORECASE,
)

# Culinary pantry exceptions where a word like "wine" or "beer" is strictly non-alcoholic food (never in DRINKS)
CULINARY_FOOD_ALLOW_RE = re.compile(
    r"\b(wine\s+vinegar|cider\s+vinegar|beer\s+battered|ale\s+pie|steak\s*&\s*ale|steak\s+and\s+ale|"
    r"ginger\s+beer|root\s+beer|wine\s+gums)\b",
    re.IGNORECASE,
)

# Strictly banned toiletries, health/beauty, household, baby, pet, tobacco/vapes, flowers/plants, non-food
NON_FOOD_BANNED_RE = re.compile(
    r"\b("
    # Toiletries & Health/Beauty
    r"shampoo|conditioner|shower\s+gel|body\s+wash|hand\s+wash|hand\s+soap|bar\s+soap|liquid\s+soap|"
    r"bath\s+salts|bubble\s+bath|skincare|moisturiser|moisturizer|cleanser|micellar|face\s+cream|"
    r"eye\s+cream|facial\s+serum|night\s+cream|day\s+cream|sun\s+cream|sunscreen|spf\s*\d+|"
    r"toothpaste|toothbrush|mouthwash|dental\s+floss|interdental|deodorant|antiperspirant|"
    r"paracetamol|ibuprofen|aspirin|antihistamine|cough\s+syrup|lozenges|cold\s*&\s*flu|"
    r"plasters|bandage|first\s+aid|cosmetics|mascara|lipstick|lip\s+balm|foundation|concealer|"
    r"nail\s+polish|perfume|eau\s+de|aftershave|razor|shaving\s+foam|shaving\s+gel|"
    r"tampons?|sanitary\s+pads?|panty\s+liners?|cotton\s+wool|cotton\s+buds|wet\s+wipes|"
    r"vitamins?|multivitamin|cod\s+liver\s+oil|supplement\s+tablets?|capsules|"
    # Household & Cleaning
    r"bleach|disinfectant|detergent|washing\s+up\s+liquid|dishwasher\s+tablets?|rinse\s+aid|"
    r"fabric\s+softener|laundry\s+pods?|laundry\s+liquid|washing\s+powder|stain\s+remover|"
    r"toilet\s+roll|toilet\s+tissue|kitchen\s+roll|facial\s+tissues?|bin\s+bags?|refuse\s+sacks?|"
    r"cling\s+film|kitchen\s+foil|aluminium\s+foil|baking\s+parchment|freezer\s+bags?|sandwich\s+bags?|"
    r"air\s+freshener|reed\s+diffuser|scented\s+candle|tea\s+lights?|batteries|sponges?|scourers?|"
    r"surface\s+cleaner|glass\s+cleaner|limescale|drain\s+unblocker|descaler|carrier\s+bag|"
    # Baby & Nappies
    r"nappy|nappies|pull[\s\-]?ups|baby\s+wipes|nappy\s+sacks?|baby\s+formula|follow\s+on\s+milk|"
    r"infant\s+milk|baby\s+pouch|baby\s+food|toddler\s+snack|"
    # Pet Food & Care
    r"cat\s+food|dog\s+food|puppy\s+food|kitten\s+food|cat\s+treats?|dog\s+treats?|cat\s+litter|"
    r"pet\s+food|pet\s+treats?|bird\s+seed|suet\s+balls?|"
    # Tobacco & Vapes
    r"tobacco|cigarette|cigarettes|e[\s\-]?cigarette|vape|vapes|vaping|nicotine\s+pouch|rolling\s+papers?|"
    # Flowers & Plants & Specialbuys Non-Food
    r"bouquet|tulips|daffodils|roses\s+bunch|chrysanthemums?|lilies|houseplant|potted\s+plant|"
    r"orchid|compost|potting\s+mix|wrapping\s+paper|gift\s+wrap|greeting\s+card|christmas\s+lights?"
    r")\b",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class SkuSpec:
    sku: str
    name: str
    pack_size: str
    aisle: str  # One of ALLOWED_AISLES
    baseline_pence: int
    search_query: str = ""


# Exact 118 ALDI UK SKU reference catalogue for TrolleyPop
CATALOGUE: tuple[SkuSpec, ...] = (
    # PRODUCE (24)
    SkuSpec("p_baby_tomatoes", "Baby Plum Tomatoes", "325g", "PRODUCE", 95),
    SkuSpec("p_red_onions", "Red Onions", "1kg", "PRODUCE", 99),
    SkuSpec("p_brown_onions", "Brown Onions", "1kg", "PRODUCE", 95),
    SkuSpec("p_garlic", "Garlic Bulbs", "4 pack", "PRODUCE", 95, "Garlic 4"),
    SkuSpec("p_mixed_peppers", "Mixed Bell Peppers", "3 pack", "PRODUCE", 169, "Mixed Peppers 3"),
    SkuSpec("p_broccoli", "Broccoli Head", "360g", "PRODUCE", 79, "Broccoli"),
    SkuSpec("p_baby_spinach", "Baby Leaf Spinach", "240g", "PRODUCE", 99, "Baby Spinach"),
    SkuSpec("p_mushrooms", "Closed Cup Mushrooms", "400g", "PRODUCE", 109),
    SkuSpec("p_carrots", "British Carrots", "1kg", "PRODUCE", 69, "Carrots 1kg"),
    SkuSpec("p_baby_potatoes", "Baby New Potatoes", "1kg", "PRODUCE", 119, "Baby Potatoes"),
    SkuSpec("p_baking_potatoes", "Baking Potatoes", "4 pack", "PRODUCE", 79),
    SkuSpec("p_sweet_potatoes", "Sweet Potatoes", "1kg", "PRODUCE", 129),
    SkuSpec("p_courgettes", "Courgettes", "3 pack", "PRODUCE", 149),
    SkuSpec("p_mixed_salad", "Bistro Salad Bag", "120g", "PRODUCE", 99, "Bistro Salad"),
    SkuSpec("p_cucumber", "Whole Cucumber", "1 each", "PRODUCE", 89, "Cucumber"),
    SkuSpec("p_spring_onions", "Spring Onions", "100g", "PRODUCE", 65),
    SkuSpec("p_fresh_coriander", "Fresh Coriander", "30g", "PRODUCE", 65, "Coriander"),
    SkuSpec("p_lemons", "Unwaxed Lemons", "4 pack", "PRODUCE", 99, "Lemons"),
    SkuSpec("p_bananas", "Fairtrade Bananas", "5 pack", "PRODUCE", 78, "Bananas 5"),
    SkuSpec("p_apples", "Gala Apples", "6 pack", "PRODUCE", 149),
    SkuSpec("p_easy_peelers", "Easy Peelers Net", "600g", "PRODUCE", 139, "Easy Peelers"),
    SkuSpec("p_stir_fry_veg", "Crunchy Stir Fry Mix", "320g", "PRODUCE", 109, "Stir Fry"),
    SkuSpec("p_grapes", "Red Seedless Grapes", "200g", "PRODUCE", 95, "Red Seedless Grapes 200g"),
    SkuSpec("p_limes", "Fresh Limes", "4 pack", "PRODUCE", 89, "Limes"),
    # BAKERY (11)
    SkuSpec("b_wholemeal_loaf", "Wholemeal Toastie Loaf", "800g", "BAKERY", 75, "Wholemeal Bread 800g"),
    SkuSpec("b_sourdough", "White Sourdough Boule", "500g", "BAKERY", 169, "Sourdough"),
    SkuSpec("b_tortilla_wraps", "Plain Tortilla Wraps", "8 pack", "BAKERY", 99, "Tortilla Wraps 8"),
    SkuSpec("b_naan", "Garlic & Coriander Naan", "2 pack", "BAKERY", 99, "Garlic Coriander Naan"),
    SkuSpec("b_plain_naan", "Plain Flame-Baked Naan", "2 pack", "BAKERY", 95, "Plain Naan"),
    SkuSpec("b_brioche_buns", "Brioche Burger Buns", "4 pack", "BAKERY", 119),
    SkuSpec("b_pitta", "Wholemeal Pitta Breads", "6 pack", "BAKERY", 69, "Wholemeal Pitta"),
    SkuSpec("b_crumpets", "British Crumpets", "6 pack", "BAKERY", 45, "Crumpets 6"),
    SkuSpec("b_bagels", "Plain New York Bagels", "5 pack", "BAKERY", 109, "Plain Bagels"),
    SkuSpec("b_garlic_baguette", "Garlic & Herb Baguette", "170g", "BAKERY", 39, "Garlic Baguette"),
    SkuSpec("b_flatbreads", "Flame Baked Flatbreads", "4 pack", "BAKERY", 145, "Flame Baked Flatbreads"),
    # MEAT_FISH (16)
    SkuSpec("m_chicken_breast", "British Chicken Breast Fillets", "650g", "MEAT_FISH", 449, "Chicken Breast Fillets 650g"),
    SkuSpec("m_chicken_thighs", "Boneless Chicken Thighs", "500g", "MEAT_FISH", 349, "Chicken Thigh Fillets"),
    SkuSpec("m_beef_mince", "5% Fat Beef Mince", "500g", "MEAT_FISH", 369, "5% Beef Mince 500g"),
    SkuSpec("m_pork_sausages", "British Pork Sausages", "454g (8 pack)", "MEAT_FISH", 219, "Pork Sausages 8"),
    SkuSpec("m_turkey_mince", "Lean Turkey Mince", "500g", "MEAT_FISH", 349, "Turkey Mince"),
    SkuSpec("m_bacon_lardons", "Smoked Bacon Lardons", "200g", "MEAT_FISH", 169, "Smoked Bacon Lardons"),
    SkuSpec("m_chorizo", "Spanish Chorizo Ring", "225g", "MEAT_FISH", 219, "Chorizo Ring"),
    SkuSpec("m_salmon_fillets", "Scottish Salmon Fillets", "240g (2 pack)", "MEAT_FISH", 399, "Scottish Salmon Fillets 240g"),
    SkuSpec("m_king_prawns", "Cooked King Prawns", "180g", "MEAT_FISH", 279, "Cooked King Prawns"),
    SkuSpec("m_chicken_goujons", "Southern Fried Chicken Goujons", "270g", "MEAT_FISH", 249, "Southern Fried Chicken Goujons"),
    SkuSpec("m_beef_burgers", "Quarter Pounder Beef Burgers", "454g (4 pack)", "MEAT_FISH", 329, "Quarter Pounder Beef Burgers"),
    SkuSpec("m_ham_slices", "Wiltshire Cured Ham", "120g", "MEAT_FISH", 179, "Wiltshire Cured Ham"),
    SkuSpec("m_tofu", "Extra Firm Plain Tofu", "280g", "MEAT_FISH", 129, "Plain Tofu"),
    SkuSpec("m_veggie_sausages", "Plant Menu Veggie Sausages", "300g (6 pack)", "MEAT_FISH", 179, "Plant Menu Sausages"),
    SkuSpec("m_chicken_wings", "British Chicken Wings", "1kg", "MEAT_FISH", 209, "Chicken Wings 1kg"),
    SkuSpec("m_salami", "Snack Salami Slices", "100g", "MEAT_FISH", 199, "Snack Salami 100g"),
    # CHILLED (15)
    SkuSpec("c_cheddar", "Mature British Cheddar", "400g", "CHILLED", 269, "Mature Cheddar 400g"),
    SkuSpec("c_halloumi", "Cypriot Halloumi", "225g", "CHILLED", 219, "Halloumi 225g"),
    SkuSpec("c_greek_yogurt", "0% Fat Greek Style Yogurt", "500g", "CHILLED", 119, "Greek Style Yogurt 500g"),
    SkuSpec("c_semi_milk", "British Semi-Skimmed Milk", "2.27L (4 pint)", "CHILLED", 145, "British Semi Skimmed Milk 4 pint"),
    SkuSpec("c_oat_milk", "Barista Oat Drink", "1L", "CHILLED", 119, "Oat Drink 1L"),
    SkuSpec("c_butter", "British Salted Butter", "250g", "CHILLED", 179, "Salted Butter 250g"),
    SkuSpec("c_creme_fraiche", "Reduced Fat Crème Fraîche", "300ml", "CHILLED", 109, "Creme Fraiche 300ml"),
    SkuSpec("c_soured_cream", "British Soured Cream", "300ml", "CHILLED", 95, "Soured Cream 300ml"),
    SkuSpec("c_eggs", "Free Range Medium Eggs", "6 pack", "CHILLED", 149, "Free Range Medium Eggs 6"),
    SkuSpec("c_mozzarella", "Italian Mozzarella Ball", "125g", "CHILLED", 69, "Mozzarella 125g"),
    SkuSpec("c_parmesan", "Grated Italian Hard Cheese", "100g", "CHILLED", 149, "Grated Hard Cheese"),
    SkuSpec("c_houmous", "Classic Houmous", "200g", "CHILLED", 99, "Houmous 200g"),
    SkuSpec("c_fresh_soup", "Tomato & Basil Fresh Soup", "600g", "CHILLED", 149, "Tomato Basil Soup 600g"),
    SkuSpec("c_gnocchi", "Fresh Potato Gnocchi", "500g", "CHILLED", 99, "Potato Gnocchi 500g"),
    SkuSpec("c_katsu_sauce", "Katsu Curry Cooking Sauce", "350g", "CHILLED", 109, "Katsu Curry Sauce"),
    # CUPBOARD (27)
    SkuSpec("cp_penne", "Italian Penne Pasta", "500g", "CUPBOARD", 41, "Penne Pasta 500g"),
    SkuSpec("cp_spaghetti", "Italian Spaghetti", "500g", "CUPBOARD", 41, "Spaghetti 500g"),
    SkuSpec("cp_basmati", "Basmati Rice", "1kg", "CUPBOARD", 145, "Basmati Rice 1kg"),
    SkuSpec("cp_micro_rice", "Microwave Golden Vegetable Rice", "250g", "CUPBOARD", 49, "Golden Vegetable Rice 250g"),
    SkuSpec("cp_egg_noodles", "Medium Egg Noodles", "250g", "CUPBOARD", 85, "Egg Noodles"),
    SkuSpec("cp_chopped_toms", "Chopped Tomatoes", "400g", "CUPBOARD", 39, "Chopped Tomatoes 400g"),
    SkuSpec("cp_passata", "Italian Sieved Passata", "500g", "CUPBOARD", 59, "Passata 500g"),
    SkuSpec("cp_green_pesto", "Green Basil Pesto", "190g", "CUPBOARD", 99, "Green Pesto 190g"),
    SkuSpec("cp_red_pesto", "Sun-Dried Tomato Pesto", "190g", "CUPBOARD", 99, "Red Pesto 190g"),
    SkuSpec("cp_tikka_sauce", "Tikka Masala Sauce Jar", "500g", "CUPBOARD", 99, "Tikka Masala Sauce 500g"),
    SkuSpec("cp_coconut_milk", "Light Coconut Milk", "400ml", "CUPBOARD", 79, "Coconut Milk 400ml"),
    SkuSpec("cp_kidney_beans", "Red Kidney Beans in Water", "400g", "CUPBOARD", 49, "Red Kidney Beans 400g"),
    SkuSpec("cp_chickpeas", "Chickpeas in Water", "400g", "CUPBOARD", 49, "Chickpeas 400g"),
    SkuSpec("cp_baked_beans", "Baked Beans in Tomato Sauce", "410g", "CUPBOARD", 42, "Baked Beans 410g"),
    SkuSpec("cp_tuna", "Tuna Chunks in Spring Water", "4 x 145g", "CUPBOARD", 279, "Tuna Chunks Spring Water 4"),
    SkuSpec("cp_sweetcorn", "Supersweet Sweetcorn Tin", "325g", "CUPBOARD", 59, "Sweetcorn 325g"),
    SkuSpec("cp_mayo", "Real Mayonnaise", "500ml", "CUPBOARD", 109, "Mayonnaise 500ml"),
    SkuSpec("cp_olive_oil", "Olive Oil", "750ml", "CUPBOARD", 449, "Olive Oil 750ml"),
    SkuSpec("cp_soy_sauce", "Dark Soy Sauce", "150ml", "CUPBOARD", 69, "Dark Soy Sauce 150ml"),
    SkuSpec("cp_honey", "Clear Blossom Honey", "340g", "CUPBOARD", 149, "Clear Honey 340g"),
    SkuSpec("cp_fajita_kit", "Smoky BBQ Fajita Seasoning", "35g", "CUPBOARD", 59, "Fajita Seasoning"),
    SkuSpec("cp_oats", "Scottish Porridge Oats", "1kg", "CUPBOARD", 90, "Porridge Oats 1kg"),
    SkuSpec("cp_olives", "Pitted Green Olives", "165g", "CUPBOARD", 119, "Pitted Green Olives"),
    SkuSpec("cp_spices_salt", "Seasoning & Spice Staples", "100g", "CUPBOARD", 89, "Ground Paprika"),
    SkuSpec("cp_bbq_sauce", "Original BBQ Sauce", "480g", "CUPBOARD", 89, "Original BBQ Sauce 480g"),
    SkuSpec("cp_sweet_chilli", "Sweet Chilli Sauce", "120g", "CUPBOARD", 49, "Sweet Chilli Stir Fry Sauce 120g"),
    SkuSpec("cp_hot_sauce", "Hot Chilli Sauce", "150ml", "CUPBOARD", 89, "Hot Chilli Sauce 150ml"),
    # SNACKS (11)
    SkuSpec("s_crisps", "Ready Salted Ridged Crisps", "6 pack", "SNACKS", 135, "Ready Salted Crisps 6"),
    SkuSpec("s_rice_cakes", "Salted Caramel Rice Cakes", "135g", "SNACKS", 89, "Salted Caramel Rice Cakes"),
    SkuSpec("s_dark_choc", "Moser Roth 70% Dark Chocolate", "125g (5 bars)", "SNACKS", 149, "Moser Roth Dark Chocolate 70%"),
    SkuSpec("s_oat_bars", "Protein Peanut & Choc Bars", "4 pack", "SNACKS", 169, "Protein Peanut Chocolate Bars"),
    SkuSpec("s_popcorn", "Sweet & Salty Popcorn", "6 pack", "SNACKS", 119, "Sweet Salty Popcorn 6"),
    SkuSpec("s_pretzels", "Salted Pretzel Thins", "150g", "SNACKS", 99, "Pretzel Thins"),
    SkuSpec("s_digestives", "Milk Chocolate Digestives", "300g", "SNACKS", 79, "Milk Chocolate Digestives 300g"),
    SkuSpec("s_mixed_nuts", "Roasted Salted Cashews", "150g", "SNACKS", 189, "Roasted Salted Cashews"),
    SkuSpec("s_cheese_twists", "Cheddar Cheese Straws", "125g", "SNACKS", 115, "Cheese Twists"),
    SkuSpec("s_jammie_wheels", "Jammie Wheels Biscuits", "140g", "SNACKS", 55, "Jammie Wheels"),
    SkuSpec("s_cream_crackers", "Cream Crackers", "300g", "SNACKS", 49, "Cream Crackers 300g"),
    # DRINKS (6)
    SkuSpec("d_tea_bags", "Gold Label Tea Bags", "80 pack", "DRINKS", 159, "Gold Label Tea Bags 80"),
    SkuSpec("d_coffee", "Alcafé Rich Roast Instant Coffee", "200g", "DRINKS", 219, "Rich Roast Instant Coffee 200g"),
    SkuSpec("d_orange_squash", "Double Strength Orange Squash", "1.5L", "DRINKS", 109, "Orange Squash 1.5L"),
    SkuSpec("d_sparkling_water", "Sparkling Scottish Water", "4 x 1L", "DRINKS", 149, "Sparkling Water 4"),
    SkuSpec("d_cola_zero", "Vive ZX Zero Sugar Cola", "6 x 330ml", "DRINKS", 199, "Vive Zero Sugar Cola"),
    SkuSpec("d_apple_juice", "100% Pressed Apple Juice", "1L", "DRINKS", 125, "Apple Juice 1L"),
    # FROZEN (8)
    SkuSpec("f_peas", "Garden Peas", "900g", "FROZEN", 99, "Frozen Garden Peas 900g"),
    SkuSpec("f_sweetcorn", "Supersweet Frozen Sweetcorn", "900g", "FROZEN", 109, "Frozen Sweetcorn 900g"),
    SkuSpec("f_chicken_strips", "Crispy Breaded Chicken Strips", "450g", "FROZEN", 269, "Chicken Strips 450g"),
    SkuSpec("f_fish_fingers", "Omega-3 Cod Fish Fingers", "10 pack", "FROZEN", 249, "Cod Fish Fingers 10"),
    SkuSpec("f_oven_chips", "Skin-On Fries", "1kg", "FROZEN", 169, "Skin On Fries"),
    SkuSpec("f_mixed_veg", "Steam Bag Mixed Vegetables", "640g (4 bags)", "FROZEN", 139, "Steam Bags Vegetables"),
    SkuSpec("f_berries", "Mixed Summer Fruits", "500g", "FROZEN", 219, "Frozen Summer Fruits 500g"),
    SkuSpec("f_meatballs", "Swedish Style Beef Meatballs", "480g", "FROZEN", 249, "Frozen Beef Meatballs"),
)

CATALOGUE_BY_SKU = {spec.sku: spec for spec in CATALOGUE}
EXPECTED_CORE_ITEM_KEYS = {"sku", "pricePence", "packSizeDisplay", "isSuperSix", "inStock"}
EXPECTED_CATALOG_ITEM_KEYS = {
    "sku", "name", "brand", "aisle", "pricePence",
    "packSizeDisplay", "isSuperSix", "inStock", "region", "productUrl",
}

AISLE_EXPECTED_SLUGS: dict[str, tuple[str, ...]] = {
    "PRODUCE": ("fresh-food", "fruit", "vegetables", "salad"),
    "BAKERY": ("bakery", "bread", "wraps", "chilled-food"),
    "MEAT_FISH": ("fresh-food", "chilled-food", "meat", "fish", "poultry", "vegetarian", "vegan", "plant"),
    "CHILLED": ("chilled-food", "dairy", "cheese", "milk", "yogurt", "eggs", "fresh-food", "bakery"),
    "CUPBOARD": ("food-cupboard", "tins", "pasta", "rice", "sauces", "cooking", "cereals"),
    "SNACKS": ("food-cupboard", "crisps", "snacks", "biscuits", "chocolate", "confectionery", "nuts"),
    "DRINKS": ("drinks", "tea", "coffee", "juice", "squash", "water", "soft-drinks", "plant-based"),
    "FROZEN": ("frozen-food",),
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
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value if is_valid_price(value) else None
    if isinstance(value, float):
        pence = int(round(value * 100)) if value < 100 else int(round(value))
        return pence if is_valid_price(pence) else None
    if isinstance(value, str):
        cleaned = value.strip().lower().replace(",", "")
        if "€" in cleaned or "eur" in cleaned:
            return None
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
    s = size_text.lower().replace(",", "")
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
    m = re.search(r"(\d+(?:\.\d+)?)\s*pints?\b", s)
    if m:
        return ("ml", float(m.group(1)) * 568.26)
    m = re.search(r"(\d+)\s*(?:pack|each|pk|bars|bags|tea\s*bags|eggs)?\b", s)
    if m:
        return ("count", float(m.group(1)))
    return None


def polite_get_json(url: str) -> tuple[int, dict[str, Any] | None]:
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


def is_banned_text(name: str, brand: str, aisle: str, extra_text: str = "") -> str | None:
    """Return ban reason if item violates England / No-Alcohol / No-Toiletries / No-Non-Food rules."""
    combined = f"{brand} {name} {extra_text}".strip()
    if NON_ENGLAND_REGION_RE.search(combined):
        return "non_england_region"
    if NON_FOOD_BANNED_RE.search(combined):
        return "toiletries_or_non_food"
    if ALCOHOL_RE.search(combined):
        # Strictly zero alcohol / 0% beer / 0% wine in DRINKS (and anywhere unless harmless culinary food)
        if aisle == "DRINKS":
            return "alcohol_in_drinks"
        if not CULINARY_FOOD_ALLOW_RE.search(combined):
            return "alcohol_banned"
    return None


def is_product_allowed(product: dict[str, Any], aisle: str) -> tuple[bool, str]:
    """Strict ingestion filter for raw ALDI UK v3 product objects."""
    if aisle not in ALLOWED_AISLES:
        return False, "disallowed_aisle"

    if product.get("alcohol") is True:
        return False, "alcohol_flag"

    age = product.get("ageRestriction")
    if isinstance(age, (int, float)) and age >= 18:
        return False, "age_restricted"

    price_obj = product.get("price") or {}
    if isinstance(price_obj, dict):
        ccy = price_obj.get("currencyCode")
        if ccy and ccy != "GBP":
            return False, f"non_gbp_{ccy}"

    cats = product.get("categories") or []
    for c in cats:
        cid = str(c.get("id") or "")
        slug = str(c.get("urlSlugText") or "").lower()
        if cid in EXCLUDED_CATEGORY_IDS:
            return False, f"excluded_cat_{cid}"
        if any(bad in slug for bad in EXCLUDED_CATEGORY_SLUGS):
            return False, f"excluded_slug_{slug}"

    name = str(product.get("name") or "").strip()
    brand = str(product.get("brandName") or "").strip()
    extra = " ".join(
        str(product.get(k) or "")
        for k in ("discontinuedNote", "notForSaleReason", "urlSlugText")
    )
    reason = is_banned_text(name, brand, aisle, extra)
    if reason:
        return False, reason

    return True, "ok"


def resolve_england_service_point(postcode: str) -> str | None:
    """
    Resolve an England ALDI store servicePoint ID from an env-supplied postcode.
    Never logs the raw postcode. Rejects non-England postcodes cleanly.
    """
    cleaned = re.sub(r"\s+", "", postcode.strip().upper())
    if not cleaned:
        return None

    status, pc_data = polite_get_json(f"{POSTCODES_IO_BASE}/{urllib.parse.quote(cleaned)}")
    if status != 200 or not isinstance(pc_data, dict):
        print("[warn] Could not resolve postcode coordinates; falling back to general England aldi.co.uk")
        return None

    result = pc_data.get("result") or {}
    country = str(result.get("country") or "")
    if country.lower() != "england":
        print(f"[warn] Supplied postcode is outside England ({country!r}); falling back to general England aldi.co.uk")
        return None

    lat = result.get("latitude")
    lon = result.get("longitude")
    if lat is None or lon is None:
        return None

    sp_url = f"{ALDI_SERVICE_POINTS_BASE}?latitude={lat}&longitude={lon}&radius=25"
    sp_status, sp_data = polite_get_json(sp_url)
    if sp_status != 200 or not isinstance(sp_data, dict):
        print("[warn] ALDI store lookup unavailable; falling back to general England aldi.co.uk")
        return None

    stores = sp_data.get("data") or []
    if not stores:
        print("[warn] No nearby England ALDI store found; falling back to general England aldi.co.uk")
        return None

    # Prefer exact postcode match, else closest store in England
    chosen = None
    for s in stores:
        addr = s.get("address") or {}
        region_name = str(addr.get("regionName") or "").lower()
        if any(w in region_name for w in ("scotland", "strathclyde", "lothian", "highland", "grampian", "fife", "tayside", "northern ireland")):
            continue
        store_zip = re.sub(r"\s+", "", str(addr.get("zipCode") or "").upper())
        if store_zip == cleaned:
            chosen = s
            break
        if chosen is None:
            chosen = s

    if not chosen or not chosen.get("id"):
        return None

    store_id = str(chosen["id"])
    city = str((chosen.get("address") or {}).get("city") or "England")
    print(f"[info] Resolved local England ALDI store: servicePoint={store_id} ({city})")
    return store_id


def build_search_url(
    *,
    service_point: str | None,
    limit: int,
    offset: int = 0,
    query: str | None = None,
    category_key: str | None = None,
) -> str:
    params: dict[str, Any] = {
        "currency": "GBP",
        "serviceType": "walk-in",
        "limit": limit,
        "offset": offset,
        "getNotForSaleProducts": 0,
    }
    if service_point:
        params["servicePoint"] = service_point
    if query:
        params["q"] = query
    if category_key:
        params["categoryKey"] = category_key
    return f"{ALDI_SEARCH_BASE}?{urllib.parse.urlencode(params)}"


def fetch_super_six_skus(service_point: str | None) -> set[str]:
    url = build_search_url(service_point=service_point, limit=ALDI_SEARCH_LIMIT, query="super 6")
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


def make_product_url(product: dict[str, Any]) -> str:
    sku = str(product.get("sku") or "").strip()
    slug = str(product.get("urlSlugText") or "").strip().strip("/")
    if slug and sku:
        return f"https://www.aldi.co.uk/product/{slug}-{sku}"
    if slug:
        return f"https://www.aldi.co.uk/product/{slug}"
    return f"https://www.aldi.co.uk/product/{sku}"


def fetch_full_england_catalog(
    service_point: str | None,
    super_six_skus: set[str],
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]], str]:
    """
    Fetch the full everyday ALDI England food & soft-drink catalog across strictly
    the 8 approved grocery aisles. Returns:
      - catalog_by_sku (clean schema dicts for aldi-england-full-catalog.json)
      - raw_products (raw ALDI objects for fast local matching of the 118 TrolleyPop SKUs)
      - status string
    """
    catalog_by_sku: dict[str, dict[str, Any]] = {}
    raw_by_sku: dict[str, dict[str, Any]] = {}
    blocked = 0
    filtered_out = 0

    for category_key, aisle in CATEGORY_FETCH_PLAN:
        offset = 0
        while True:
            time.sleep(REQUEST_DELAY_SECONDS)
            url = build_search_url(
                service_point=service_point,
                limit=ALDI_PAGE_LIMIT,
                offset=offset,
                category_key=category_key,
            )
            code, payload = polite_get_json(url)
            if code in (403, 429):
                blocked += 1
                break
            if code != 200 or not isinstance(payload, dict):
                break

            products = payload.get("data") or []
            if not products:
                break

            for product in products:
                aldi_sku = str(product.get("sku") or "").strip()
                if not aldi_sku or aldi_sku in catalog_by_sku:
                    continue

                allowed, _ = is_product_allowed(product, aisle)
                if not allowed:
                    filtered_out += 1
                    continue

                # Keep active everyday England range (skip discontinued lines in full catalog)
                if bool(product.get("discontinued", False)):
                    continue

                price_obj = product.get("price") or {}
                pence = (
                    parse_gbp_to_pence(price_obj.get("amount"))
                    or parse_gbp_to_pence(price_obj.get("amountRelevantDisplay"))
                    if isinstance(price_obj, dict)
                    else parse_gbp_to_pence(price_obj)
                )
                if not is_valid_price(pence):
                    continue

                name = str(product.get("name") or "").strip()
                raw_brand = str(product.get("brandName") or "").strip()
                brand = "ALDI" if (not raw_brand or raw_brand.upper() == "BRAND MISSING") else raw_brand
                pack = str(product.get("sellingSize") or "").strip() or "1 pack"
                if not name:
                    continue

                has_discount = bool(
                    isinstance(price_obj, dict)
                    and price_obj.get("wasPriceDisplay")
                    and price_obj.get("savingsDisplay")
                )
                is_super_six = aisle in {"PRODUCE", "MEAT_FISH"} and (
                    aldi_sku in super_six_skus or has_discount
                )

                catalog_by_sku[aldi_sku] = {
                    "sku": aldi_sku,
                    "name": name,
                    "brand": brand,
                    "aisle": aisle,
                    "pricePence": pence,
                    "packSizeDisplay": pack,
                    "isSuperSix": is_super_six,
                    "inStock": True,
                    "region": REGION,
                    "productUrl": make_product_url(product),
                }
                raw_by_sku[aldi_sku] = product

            total_count = int((payload.get("meta") or {}).get("pagination", {}).get("totalCount") or 0)
            offset += ALDI_PAGE_LIMIT
            if offset >= total_count or len(products) < ALDI_PAGE_LIMIT:
                break

        if blocked >= 3:
            return catalog_by_sku, list(raw_by_sku.values()), f"rate_limited_after_{len(catalog_by_sku)}_items"

    return catalog_by_sku, list(raw_by_sku.values()), f"ok_{len(catalog_by_sku)}_items_filtered_{filtered_out}"


def tokenise(text: str) -> set[str]:
    words = set(re.findall(r"[a-z0-9]+", text.lower()))
    return {w for w in words if len(w) > 1 and w not in STOPWORDS}


def extract_aldi_candidate(
    products: list[dict[str, Any]],
    spec: SkuSpec,
    super_six_skus: set[str],
) -> dict[str, Any] | None:
    if not products:
        return None

    target_tokens = tokenise(spec.name) or set(re.findall(r"[a-z0-9]+", spec.name.lower()))
    target_qty = parse_quantity(spec.pack_size)
    expected_slugs = AISLE_EXPECTED_SLUGS.get(spec.aisle, ())

    best_score = -999.0
    best_item: dict[str, Any] | None = None

    for product in products:
        allowed, _ = is_product_allowed(product, spec.aisle)
        if not allowed:
            continue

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

        if pence < int(spec.baseline_pence * 0.30) or pence > int(spec.baseline_pence * 2.60):
            continue

        cats_slugs = " ".join(str(c.get("urlSlugText") or "") for c in (product.get("categories") or [])).lower()

        is_frozen_cat = "frozen-food" in cats_slugs or "frozen" in title_lower
        if spec.aisle == "FROZEN" and not is_frozen_cat:
            continue
        if spec.aisle in {"PRODUCE", "MEAT_FISH", "CHILLED", "BAKERY"} and "frozen-food" in cats_slugs:
            continue

        if spec.sku == "c_semi_milk" and "uht" in title_lower:
            continue

        if spec.sku == "cp_sweet_chilli" and any(w in title_lower for w in ("rice cake", "cracker", "crisp", "wave", "pizza", "skewer")):
            continue

        if spec.sku == "cp_hot_sauce" and any(w in title_lower for w in ("con carne", "cooking", "pasta", "peanut", "beans", "rice", "noodle", "sweet chilli")):
            continue

        if spec.aisle == "MEAT_FISH" and spec.sku not in {"m_tofu", "m_veggie_sausages"}:
            if any(w in title_lower for w in ("vegan", "meat free", "plant menu", "vegetarian")):
                continue

        cand_tokens = tokenise(combined_title)
        overlap = len(target_tokens & cand_tokens) / max(len(target_tokens), 1)
        if overlap < 0.34:
            continue

        score = overlap * 5.0

        if any(slug in cats_slugs for slug in expected_slugs):
            score += 2.0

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

        price_ratio = abs(pence - spec.baseline_pence) / max(spec.baseline_pence, 1)
        score -= min(price_ratio, 1.5)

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
    is_super_six = spec.aisle in {"PRODUCE", "MEAT_FISH"} and (
        aldi_sku in super_six_skus or has_discount
    )
    in_stock = not bool(best_item.get("discontinued", False))

    return {
        "sku": spec.sku,
        "pricePence": pence,
        "packSizeDisplay": spec.pack_size,
        "isSuperSix": is_super_six,
        "inStock": in_stock,
    }


def match_core_skus(
    raw_catalog: list[dict[str, Any]],
    service_point: str | None,
    super_six_skus: set[str],
) -> tuple[dict[str, dict[str, Any]], str]:
    """
    Match the 118 TrolleyPop SKUs: first query targeted ALDI search (best relevance),
    falling back to the already-fetched England catalog in memory if needed.
    """
    updates: dict[str, dict[str, Any]] = {}
    for spec in CATALOGUE:
        # First try matching directly from the already-fetched full England catalog
        matched = extract_aldi_candidate(raw_catalog, spec, super_six_skus)
        if matched:
            updates[spec.sku] = matched
            continue

        # Targeted fallback search for any SKU not matched from category browse
        time.sleep(REQUEST_DELAY_SECONDS)
        query = spec.search_query or spec.name
        url = build_search_url(service_point=service_point, limit=ALDI_SEARCH_LIMIT, query=query)
        code, payload = polite_get_json(url)
        if code in (403, 429):
            return updates, f"rate_limited_after_{len(updates)}_items_http_{code}"
        if code == 200 and isinstance(payload, dict):
            products = payload.get("data") or []
            if isinstance(products, list):
                matched = extract_aldi_candidate(products, spec, super_six_skus)
                if matched:
                    updates[spec.sku] = matched

    return updates, f"ok_{len(updates)}_matched"


def load_previous_core(path: Path) -> dict[str, dict[str, Any]]:
    if not path.exists():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        out: dict[str, dict[str, Any]] = {}
        for item in raw.get("items", []):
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
        print(f"[warn] Could not load previous {path}: {exc}", file=sys.stderr)
        return {}


def load_previous_catalog(path: Path) -> dict[str, dict[str, Any]]:
    if not path.exists():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        out: dict[str, dict[str, Any]] = {}
        for item in raw.get("items", []):
            if not isinstance(item, dict):
                continue
            sku = str(item.get("sku") or "").strip()
            aisle = str(item.get("aisle") or "")
            name = str(item.get("name") or "").strip()
            brand = str(item.get("brand") or "").strip()
            pence = item.get("pricePence")
            pack = str(item.get("packSizeDisplay") or "").strip()
            url = str(item.get("productUrl") or "").strip()
            if (
                sku
                and aisle in ALLOWED_AISLES
                and name
                and is_valid_price(pence)
                and pack
                and url.startswith("https://www.aldi.co.uk/")
                and not is_banned_text(name, brand, aisle, url)
            ):
                out[sku] = {
                    "sku": sku,
                    "name": name,
                    "brand": brand or "ALDI",
                    "aisle": aisle,
                    "pricePence": pence,
                    "packSizeDisplay": pack,
                    "isSuperSix": bool(item.get("isSuperSix", False)),
                    "inStock": bool(item.get("inStock", True)),
                    "region": REGION,
                    "productUrl": url,
                }
        return out
    except Exception as exc:
        print(f"[warn] Could not load previous {path}: {exc}", file=sys.stderr)
        return {}


def validate_core_payload(payload: dict[str, Any]) -> None:
    if not isinstance(payload, dict):
        raise ValueError("Core payload must be a JSON object")
    if payload.get("version") != SCHEMA_VERSION:
        raise ValueError(f"version must be {SCHEMA_VERSION}")
    if payload.get("cadence") != CADENCE:
        raise ValueError(f"cadence must be '{CADENCE}'")
    updated_at = payload.get("updatedAtIso")
    if not isinstance(updated_at, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", updated_at):
        raise ValueError(f"updatedAtIso must be ISO-8601 UTC (got {updated_at!r})")

    items = payload.get("items")
    if not isinstance(items, list) or len(items) != len(CATALOGUE):
        raise ValueError(f"Expected {len(CATALOGUE)} core items, got {len(items) if isinstance(items, list) else type(items)}")

    seen: set[str] = set()
    for idx, item in enumerate(items):
        if not isinstance(item, dict) or set(item.keys()) != EXPECTED_CORE_ITEM_KEYS:
            raise ValueError(f"core items[{idx}] keys mismatch")
        sku = item["sku"]
        spec = CATALOGUE_BY_SKU.get(sku)
        if not spec:
            raise ValueError(f"Unknown core SKU: {sku}")
        if sku in seen:
            raise ValueError(f"Duplicate core SKU: {sku}")
        seen.add(sku)
        if not is_valid_price(item["pricePence"]):
            raise ValueError(f"Invalid pricePence for {sku}: {item['pricePence']!r}")
        if not isinstance(item["packSizeDisplay"], str) or not item["packSizeDisplay"].strip():
            raise ValueError(f"Invalid packSizeDisplay for {sku}")
        if not isinstance(item["isSuperSix"], bool) or not isinstance(item["inStock"], bool):
            raise ValueError(f"Invalid boolean flag for {sku}")
        ban = is_banned_text(spec.name, "", spec.aisle)
        if ban:
            raise ValueError(f"Core SKU {sku} tripped safety filter: {ban}")


def validate_full_catalog_payload(payload: dict[str, Any]) -> None:
    if not isinstance(payload, dict):
        raise ValueError("Full catalog payload must be a JSON object")
    if payload.get("version") != SCHEMA_VERSION:
        raise ValueError(f"version must be {SCHEMA_VERSION}")
    if payload.get("cadence") != CADENCE:
        raise ValueError(f"cadence must be '{CADENCE}'")
    if payload.get("region") != REGION:
        raise ValueError(f"region must be '{REGION}'")
    updated_at = payload.get("updatedAtIso")
    if not isinstance(updated_at, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", updated_at):
        raise ValueError(f"updatedAtIso must be ISO-8601 UTC (got {updated_at!r})")

    items = payload.get("items")
    if not isinstance(items, list) or len(items) < 100:
        raise ValueError(f"Full catalog must contain at least 100 England items, got {len(items) if isinstance(items, list) else type(items)}")

    seen: set[str] = set()
    for idx, item in enumerate(items):
        if not isinstance(item, dict) or set(item.keys()) != EXPECTED_CATALOG_ITEM_KEYS:
            raise ValueError(f"catalog items[{idx}] keys mismatch: {set(item.keys()) if isinstance(item, dict) else type(item)}")
        sku = item["sku"]
        if not isinstance(sku, str) or not sku.strip() or sku in seen:
            raise ValueError(f"Invalid or duplicate catalog SKU at index {idx}: {sku!r}")
        seen.add(sku)
        if item["aisle"] not in ALLOWED_AISLES:
            raise ValueError(f"Disallowed aisle {item['aisle']!r} for {sku}")
        if item["region"] != REGION:
            raise ValueError(f"Non-England region {item['region']!r} for {sku}")
        if not is_valid_price(item["pricePence"]):
            raise ValueError(f"Invalid pricePence for {sku}: {item['pricePence']!r}")
        if not isinstance(item["name"], str) or not item["name"].strip():
            raise ValueError(f"Empty name for {sku}")
        if not isinstance(item["brand"], str) or not item["brand"].strip():
            raise ValueError(f"Empty brand for {sku}")
        if not isinstance(item["packSizeDisplay"], str) or not item["packSizeDisplay"].strip():
            raise ValueError(f"Empty packSizeDisplay for {sku}")
        if not isinstance(item["isSuperSix"], bool) or not isinstance(item["inStock"], bool):
            raise ValueError(f"Invalid boolean flag for {sku}")
        url = item["productUrl"]
        if not isinstance(url, str) or not url.startswith("https://www.aldi.co.uk/") or "aldi.ie" in url.lower():
            raise ValueError(f"Invalid non-UK productUrl for {sku}: {url!r}")

        # Hard zero-alcohol / zero-toiletries / zero-non-England audit gate
        ban = is_banned_text(item["name"], item["brand"], item["aisle"], url)
        if ban:
            raise ValueError(f"POST-SCRAPE GATE FAILED on {sku} ({item['name']!r}, aisle={item['aisle']}): {ban}")


def write_if_changed(
    out_path: Path,
    payload: dict[str, Any],
    previous_items: list[dict[str, Any]] | None,
    validator: Any,
    force: bool,
) -> bool:
    validator(payload)
    items_changed = previous_items != payload["items"]
    if not out_path.exists() or items_changed or force:
        tmp = out_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        validator(json.loads(tmp.read_text(encoding="utf-8")))
        tmp.replace(out_path)
        return True
    return False


def main() -> int:
    parser = argparse.ArgumentParser(description="Monthly ALDI England food & soft-drinks price scraper for TrolleyPop")
    parser.add_argument("--output", default="aldi-uk-prices.json", help="Path to 118-SKU TrolleyPop JSON")
    parser.add_argument("--catalog-output", default="aldi-england-full-catalog.json", help="Path to full England 8-aisle JSON")
    parser.add_argument("--validate-only", action="store_true", help="Run strict post-scrape validation on both files and exit")
    parser.add_argument("--force", action="store_true", help="Write files even when item values are unchanged")
    args = parser.parse_args()

    core_path = Path(args.output)
    catalog_path = Path(args.catalog_output)

    if args.validate_only:
        core_data = json.loads(core_path.read_text(encoding="utf-8"))
        validate_core_payload(core_data)
        cat_data = json.loads(catalog_path.read_text(encoding="utf-8"))
        validate_full_catalog_payload(cat_data)
        aisle_counts: dict[str, int] = {}
        for item in cat_data["items"]:
            aisle_counts[item["aisle"]] = aisle_counts.get(item["aisle"], 0) + 1
        print(
            f"[ok] Validated BOTH files — zero alcohol, zero toiletries, England GBP only:\n"
            f"     - {core_path}: {len(core_data['items'])} SKUs (updatedAtIso={core_data['updatedAtIso']})\n"
            f"     - {catalog_path}: {len(cat_data['items'])} SKUs across {len(aisle_counts)} aisles {aisle_counts}"
        )
        return 0

    prev_core = load_previous_core(core_path)
    prev_catalog = load_previous_catalog(catalog_path)

    # Optional local England store lookup from env secret (never hardcoded)
    postcode = os.environ.get("ALDI_STORE_POSTCODE", "").strip()
    service_point = resolve_england_service_point(postcode) if postcode else None

    # Quick probe before full crawl
    probe_url = build_search_url(service_point=service_point, limit=ALDI_SEARCH_LIMIT, query="milk")
    probe_status, _ = polite_get_json(probe_url)
    if probe_status != 200 and service_point is not None:
        print(f"[warn] Store-specific query returned HTTP {probe_status}; falling back to general England aldi.co.uk")
        service_point = None
        probe_url = build_search_url(service_point=None, limit=ALDI_SEARCH_LIMIT, query="milk")
        probe_status, _ = polite_get_json(probe_url)

    live_core: dict[str, dict[str, Any]] = {}
    live_catalog: dict[str, dict[str, Any]] = {}

    if probe_status == 200:
        super_six_skus = fetch_super_six_skus(service_point)
        print(f"[info] Detected {len(super_six_skus)} live ALDI England Super 6 promo SKUs")

        live_catalog, raw_catalog, cat_status = fetch_full_england_catalog(service_point, super_six_skus)
        print(f"[info] Full England 8-aisle catalog crawl: {cat_status}")

        live_core, core_status = match_core_skus(raw_catalog, service_point, super_six_skus)
        print(f"[info] Core {len(CATALOGUE)}-SKU matcher: {core_status}")
    else:
        print(f"[warn] ALDI UK endpoint unavailable (HTTP {probe_status}); preserving previous valid prices.")

    now_iso = utc_now_iso()

    # Build 118-SKU core payload with zero-breakage fallback
    core_items: list[dict[str, Any]] = []
    core_stats = {"live": 0, "preserved": 0, "baseline": 0, "superSix": 0}
    for spec in CATALOGUE:
        if spec.sku in live_core:
            item = live_core[spec.sku]
            core_stats["live"] += 1
        elif spec.sku in prev_core:
            item = prev_core[spec.sku]
            core_stats["preserved"] += 1
        else:
            item = {
                "sku": spec.sku,
                "pricePence": spec.baseline_pence,
                "packSizeDisplay": spec.pack_size,
                "isSuperSix": False,
                "inStock": True,
            }
            core_stats["baseline"] += 1
        if item["isSuperSix"]:
            core_stats["superSix"] += 1
        core_items.append(item)

    core_payload = {
        "version": SCHEMA_VERSION,
        "cadence": CADENCE,
        "updatedAtIso": now_iso,
        "items": core_items,
    }

    # Build full England 8-aisle catalog with zero-breakage fallback
    merged_catalog = dict(prev_catalog)
    if live_catalog:
        # Replace with fresh England catalog while preserving any previous active items if crawl was partial
        if len(live_catalog) >= 500:
            merged_catalog = live_catalog
        else:
            merged_catalog.update(live_catalog)

    aisle_order = ["PRODUCE", "BAKERY", "MEAT_FISH", "CHILLED", "CUPBOARD", "SNACKS", "DRINKS", "FROZEN"]
    aisle_rank = {a: i for i, a in enumerate(aisle_order)}
    catalog_items = sorted(
        merged_catalog.values(),
        key=lambda x: (aisle_rank.get(x["aisle"], 99), x["name"].lower(), x["sku"]),
    )

    catalog_payload = {
        "version": SCHEMA_VERSION,
        "cadence": CADENCE,
        "region": REGION,
        "updatedAtIso": now_iso,
        "items": catalog_items,
    }

    prev_core_list = [prev_core[s.sku] for s in CATALOGUE] if len(prev_core) == len(CATALOGUE) else None
    prev_cat_list = (
        sorted(prev_catalog.values(), key=lambda x: (aisle_rank.get(x["aisle"], 99), x["name"].lower(), x["sku"]))
        if prev_catalog
        else None
    )

    wrote_core = write_if_changed(core_path, core_payload, prev_core_list, validate_core_payload, args.force)
    wrote_cat = write_if_changed(catalog_path, catalog_payload, prev_cat_list, validate_full_catalog_payload, args.force)

    print(
        f"[ok] Core feed ({core_path}): {'WROTE' if wrote_core else 'UNCHANGED'} "
        f"({len(CATALOGUE)} SKUs | live={core_stats['live']}, preserved={core_stats['preserved']}, "
        f"baseline={core_stats['baseline']}, superSix={core_stats['superSix']})"
    )
    print(
        f"[ok] Full England catalog ({catalog_path}): {'WROTE' if wrote_cat else 'UNCHANGED'} "
        f"({len(catalog_items)} clean everyday food & soft-drink items)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
