"""Regenerate README images with Pillow: python docs/images/generate_diagrams.py.

Summaries adapted from the architecture, operational and star-schema draw.io
drawings in docs/, checked against the current local pipeline and dbt models.
Pillow is a documentation-rendering dependency, not a pipeline dependency.
"""

import math
from functools import lru_cache
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

HERE = Path(__file__).resolve().parent
SCALE = 2
INK, MUTED, BLUE, TEAL = '#15283f', '#51657d', '#2458a6', '#0e746c'
FONT_DIRS = (Path('C:/Windows/Fonts'), Path('/usr/share/fonts/truetype/dejavu'))


@lru_cache
def font(size, bold=False):
    names = ('segoeuib.ttf', 'DejaVuSans-Bold.ttf') if bold else ('segoeui.ttf', 'DejaVuSans.ttf')
    for directory in FONT_DIRS:
        for name in names:
            path = directory / name
            if path.exists():
                return ImageFont.truetype(str(path), size * SCALE)
    raise RuntimeError('Install Segoe UI or DejaVu Sans to render these diagrams.')


class Diagram:
    def __init__(self, height, title, subtitle):
        self.image = Image.new('RGB', (1200 * SCALE, height * SCALE), '#f5f8fc')
        self.draw = ImageDraw.Draw(self.image)
        self.text(40, 28, title, size=30, bold=True)
        self.text(40, 76, subtitle, size=17, color=MUTED)

    def text(self, x, y, value, size=17, color=INK, bold=False):
        self.draw.text((x * SCALE, y * SCALE), value, font=font(size, bold), fill=color)

    def rect(self, x, y, w, h, fill='white', outline='#d6e0ec', radius=12):
        self.draw.rounded_rectangle(tuple(v * SCALE for v in (x, y, x+w, y+h)),
                                    radius=radius*SCALE, fill=fill, outline=outline, width=2*SCALE)

    def panel(self, x, y, w, title, lines, color=BLUE, row=28):
        self.rect(x, y, w, 60 + row * len(lines))
        self.rect(x, y, w, 47, fill=color, outline=color, radius=8)
        self.text(x+16, y+10, title, color='white', size=19, bold=True)
        for i, line in enumerate(lines):
            self.text(x+16, y+59+i*row, line, size=16)

    def arrow(self, points, color=MUTED, dashed=False):
        coords = [(int(x*SCALE), int(y*SCALE)) for x, y in points]
        for a, b in zip(coords, coords[1:]):
            if dashed:
                length = math.dist(a, b)
                for offset in range(0, int(length), 20):
                    segment = [tuple(a[k]+(b[k]-a[k])*t/length for k in (0, 1))
                               for t in (offset, min(offset+10, length))]
                    self.draw.line(segment, fill=color, width=2*SCALE)
            else:
                self.draw.line([a, b], fill=color, width=3*SCALE)
        a, b = coords[-2:]
        angle = math.atan2(b[1]-a[1], b[0]-a[0])
        self.draw.polygon([b] + [(b[0]-13*SCALE*math.cos(angle+turn),
                                  b[1]-13*SCALE*math.sin(angle+turn))
                                 for turn in (-0.45, 0.45)], fill=color)

    def save(self, name):
        self.image.save(HERE/name, optimize=True)


def architecture():
    d = Diagram(960, 'FROM MESSY SOURCE DATA TO SALES REPORTS',
                'Current local architecture | Python + DuckDB + dbt + Airflow + Streamlit')
    d.panel(40, 120, 1120, 'AIRFLOW IN DOCKER', [
        '10:20 AM Africa/Lagos | Previous completed day | One writer | Two retries | Email callbacks'], TEAL)
    d.arrow([(600, 210), (600, 258)], dashed=True)
    d.panel(40, 270, 320, '1  GENERATE', ['Python + Faker', 'Customers / products',
        'Orders / order items', 'Dated Parquet + chaos logs'])
    d.panel(440, 270, 320, '2  LOAD RAW', ['Python local loader', 'DuckDB JSON + metadata',
        'Transactional batch replacement', 'Original fields retained'])
    d.panel(840, 270, 320, '3  TRANSFORM', ['dbt staging + snapshots', 'Clean and deduplicate',
        'Customer history + joins', 'Dimensions + incremental fact'])
    d.arrow([(360, 355), (440, 355)])
    d.arrow([(760, 355), (840, 355)])
    d.arrow([(1000, 445), (1000, 485), (200, 485), (200, 530)])
    d.panel(40, 540, 320, '4  BUILD + VALIDATE', ['Daily and regional marts',
        'Keys, relationships, arithmetic', 'Source freshness', 'Optional rerun count check'])
    d.panel(440, 540, 320, '5  PUBLISH', ['Only after required checks pass', 'Versioned Parquet reports',
        'Atomic CURRENT pointer', 'Previous reports survive failure'])
    d.panel(840, 540, 320, '6  EXPLORE', ['Streamlit + Altair', 'Revenue, orders, units, AOV',
        'Regions + quality + CSV', 'Auto-sync published reports'])
    d.arrow([(360, 625), (440, 625)])
    d.arrow([(760, 625), (840, 625)])
    d.rect(40, 790, 1120, 108, fill='#e8f3f0', outline='#b7d9ce')
    d.text(60, 809, 'WHY PUBLISH SEPARATE REPORTS?', size=18, bold=True, color=TEAL)
    d.text(60, 845, 'Streamlit reads a completed version without opening the live DuckDB database during writes.')
    d.text(40, 925, 'Updated from the original architecture drawing to reflect the working local pipeline.',
           size=15, color=MUTED)
    d.save('pipeline-architecture.png')


def source_model():
    d = Diagram(940, 'THE SOURCE DATA MODEL',
                'Operational relationships | Selected fields from the simulator datasets')
    d.panel(40, 140, 450, 'CUSTOMERS', ['customer_id  [natural key]', 'first_name / last_name',
        'email / phone', 'address / city / region / country', 'customer_segment / updated_at'])
    d.panel(710, 140, 450, 'PRODUCTS', ['product_id  [natural key]', 'product_name / category / brand',
        'list_price / cost_price', 'is_active', 'updated_at'])
    d.panel(40, 535, 450, 'ORDERS', ['order_id  [natural key]', 'customer_id  [customer reference]',
        'order_placed_at / order_status', 'order_currency / payment_method', 'order_total / shipping_cost'])
    d.panel(710, 535, 450, 'ORDER ITEMS', ['order_item_id  [natural key]',
        'order_id / product_id  [references]', 'line_number / quantity', 'unit_price / unit_cost',
        'discount_amount / line_total'], TEAL)
    d.arrow([(265, 345), (265, 535)])
    d.text(280, 424, '1 customer : many orders', size=16)
    d.arrow([(935, 345), (935, 535)])
    d.text(745, 424, '1 product : many lines', size=16)
    d.arrow([(490, 650), (710, 650)])
    d.text(511, 609, '1 order : many lines', size=15)
    d.text(40, 836, 'Daily customer/product snapshots + order/item batches -> dated Parquet files -> RAW JSON',
           size=19, bold=True)
    d.text(40, 880, 'Intentional duplicates and defects remain in RAW; staging handles consistency and deduplication.',
           size=17, color=MUTED)
    d.save('source-data-model.png')


def star_schema():
    d = Diagram(1130, 'THE ANALYTICAL STAR SCHEMA',
                'Fact grain: one row per order item | Selected columns from the current dbt models')
    d.panel(40, 140, 325, 'dim_customer | SCD2', ['customer_key  [PK, hash]',
        'customer_id  [natural key]', 'name / email / address', 'region / country',
        'valid_from / valid_to', 'is_current'])
    d.panel(835, 140, 325, 'dim_product | Type 1', ['product_key  [PK, hash]',
        'product_id  [natural key]', 'product_name / category', 'brand / is_active',
        'Current list_price / cost_price'])
    d.panel(420, 215, 360, 'fct_order_items', ['order_item_id  [MERGE key]', 'order_id / line_number',
        'customer_key  [FK, version]', 'product_key  [FK]', 'order_date_key  [FK]',
        'order_placed_at / status', 'quantity / unit_price / unit_cost',
        'discount_amount / line_total', 'cost / margin / revenue', 'Quality flags + load metadata'], TEAL)
    d.panel(40, 585, 325, 'dim_date | Calendar', ['date_key  [PK, YYYYMMDD]', 'full_date',
        'day / month / quarter / year', 'ISO week / weekday', 'Calendar boundaries'])
    d.arrow([(365, 270), (393, 270), (393, 340), (420, 340)])
    d.arrow([(835, 270), (807, 270), (807, 390), (780, 390)])
    d.arrow([(365, 710), (393, 710), (393, 440), (420, 440)])
    d.text(42, 414, 'Each dimension row can describe', size=16, color=MUTED)
    d.text(42, 439, 'many fact rows (1 : many).', size=16, color=MUTED)
    d.text(836, 414, 'Customer version is resolved', size=16, color=MUTED)
    d.text(836, 439, 'at the time of the order.', size=16, color=MUTED)
    d.text(836, 494, 'Charged prices and costs', size=16, color=MUTED)
    d.text(836, 519, 'stay on historical order lines.', size=16, color=MUTED)
    d.arrow([(600, 555), (600, 835), (320, 835), (320, 875)])
    d.arrow([(600, 835), (880, 835), (880, 875)])
    d.panel(65, 885, 510, 'mart_daily_revenue', ['Grain: order date + currency',
        'Revenue / orders / units + quality counts'])
    d.panel(625, 885, 510, 'mart_daily_region_revenue', ['Grain: date + currency + country + region',
        'Historical geography + reporting measures'])
    d.text(40, 1064, 'Deterministic dimension keys | Incremental fact MERGE | Summaries rebuilt from the updated fact',
           size=17, color=MUTED)
    d.save('star-schema.png')


if __name__ == '__main__':
    architecture()
    source_model()
    star_schema()
