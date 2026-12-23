# تقرير المشروع (Keroles Shohdy)

## 1) إيه عملنا؟
خدنا بيانات مبيعات من ملف Excel وأسعار صرف من API، ونظّفناهم، وحطّيناهم في مستودع SQLite على شكل Star Schema، وجاوبنا ٥ أسئلة بـ SQL.

## 2) المصادر
- UCI Online Retail II (Excel، ١٬٠٦٧٬٣٧١ صف).
- Frankfurter API (JSON، أسعار GBP إلى EUR/USD).

## 3) الطبقات
- bronze: نسخة خام من الملف + ردود الـ API + Parquet (+ batch ملفات بتاريخ في الـ incremental).
- silver: بيانات نظيفة Parquet (+ delta بتاريخ في الـ incremental) + ملف bad_rows.csv للصفوف المستبعدة.
- gold: جداول CSV جاهزة (fact + dimensions).

## 4) الجودة
٧ قواعد: ٦ قواعد مانعة (رقم فاتورة، كود صنف، تاريخ، كمية، سعر، دولة) + قاعدة تنبيهية للعميل.
الصفوف الغلط موجودة في `data/quarantine/bad_rows.csv` ومعها سبب الاستبعاد.

## 5) الأرقام من آخر تشغيل (full refresh)
- صفوف المصدر: 1067371
- صفوف بعد إزالة التكرار: 1033036
- صفوف نظيفة: 1033031 | مستبعدة: 5
- الصفوف في المستودع: 1,033,031
- dim_date: 604 | dim_product: 5,131 | dim_customer: 5,942 | dim_country: 43 | fx_rates: 746
- نسبة الإلغاء: 15.46% (8,292 من 53,623)
- أعلى دولة: United Kingdom بـ 17,410,196.12 GBP
- أعلى منتج: REGENCY CAKESTAND 3 TIER بـ 330,590.32 GBP
- آخر watermark: 2011-12-09T12:50:00

## 6) الإثبات
- `python pipeline.py --full-refresh` مرتين: عدد fact_sales ثابت (idempotent)، والـ full refresh بيمسح الجدول مرة واحدة
  (`DELETE FROM fact_sales`) بدل مسح كل فاتورة، وفيه index على `invoice_no` لعملية الـ incremental.
- `python pipeline.py` من غير flag والملف من غير تغيير: يطبع `Incremental: kept 0` وعدد fact_sales ثابت.
- `--full-refresh` بيكتب ملفات gold الكاملة؛ الـ incremental بيكتب ملف delta بتاريخ (`gold/fact_sales_delta_*.csv`)
  وما بيمسحش الملف الكامل.
- `data/quarantine/bad_rows.csv` مش بيتكرر: الـ full refresh يستبدله، والـ incremental يدمج بدون تكرار.
- الـ FX weekends/holidays بتتعمل لها forward-fill حتى آخر تاريخ فواتير، فمفيش صفوف بأسعار NULL.
- سجل تشغيل لكل خطوة في `outputs/run_log.csv` (task, status, duration_s).
- q2_top_products يستبعد أكواد غير المنتجات (MANUAL/POST/DOT/ADJUST/CRUK/S ...) جوه `queries.sql` قبل `LIMIT`،
  فالنتيجة ١٠ صفوف كاملة مش أقل.
- bronze و silver: الـ `--full-refresh` بيكتب `retail.parquet` و`retail_clean.parquet`، والـ incremental
  بيكتب batch/delta بتاريخ وما بيمسحش الملفات الكاملة (ولو مفيش صفوف جديدة مش بيكتب حاجة).

## 7) الصور
`outputs/monthly_revenue.png` و `outputs/cancellation_trend.png`.
