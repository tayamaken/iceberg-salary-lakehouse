"""Render a Russian PDF from measured results; never insert illustrative numbers."""
import csv
import json
from pathlib import Path
from xml.sax.saxutils import escape

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import mm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import SimpleDocTemplate, Paragraph, Table, TableStyle, PageBreak, Spacer

ROOT = Path('/app')
R = ROOT / 'results'
OUT = ROOT / 'output/pdf/hw6_iceberg_report.pdf'
OUT.parent.mkdir(parents=True, exist_ok=True)
for name, font in [('DejaVu', 'DejaVuSans.ttf'), ('DejaVu-Bold', 'DejaVuSans-Bold.ttf')]:
    pdfmetrics.registerFont(TTFont(name, '/usr/share/fonts/truetype/dejavu/' + font))
pdfmetrics.registerFontFamily('DejaVu', normal='DejaVu', bold='DejaVu-Bold')
NAVY, TEAL, GRAY = [colors.HexColor(c) for c in ['#17344b', '#007f85', '#516273']]
W = A4[0] - 36 * mm
styles = {
    'body': ParagraphStyle('body', fontName='DejaVu', fontSize=9, leading=13, spaceAfter=7, textColor=NAVY),
    'small': ParagraphStyle('small', fontName='DejaVu', fontSize=7.5, leading=10, spaceAfter=5, textColor=GRAY),
    'cell': ParagraphStyle('cell', fontName='DejaVu', fontSize=7.4, leading=10, textColor=NAVY),
    'head': ParagraphStyle('head', fontName='DejaVu-Bold', fontSize=7.3, leading=10, textColor=colors.white),
    'h1': ParagraphStyle('h1', fontName='DejaVu-Bold', fontSize=21, leading=27, textColor=NAVY, spaceAfter=17),
    'h2': ParagraphStyle('h2', fontName='DejaVu-Bold', fontSize=11, leading=15, textColor=TEAL, spaceBefore=9, spaceAfter=8),
}
story = []
m = json.loads((R / 'run_summary.json').read_text())
v = json.loads((R / 'verification.json').read_text())


def p(text, style='body'):
    story.append(Paragraph(text, styles[style]))


def page(title):
    if story:
        story.append(PageBreak())
    p('ДЗ 6 · Пакетная обработка больших данных · 10.12.2026', 'small')
    p(title, 'h1')


def h(text):
    p(text, 'h2')


def table(headers, rows, widths):
    data = [[Paragraph(escape(str(x)), styles['head']) for x in headers]]
    data += [[Paragraph(escape(str(x)), styles['cell']) for x in row] for row in rows]
    t = Table(data, colWidths=[W * x for x in widths], repeatRows=1, hAlign='LEFT')
    t.setStyle(TableStyle([
        ('BACKGROUND', (0, 0), (-1, 0), NAVY), ('VALIGN', (0, 0), (-1, -1), 'TOP'),
        ('ROWBACKGROUNDS', (0, 1), (-1, -1), [colors.HexColor('#edf4f6'), colors.white]),
        ('LEFTPADDING', (0, 0), (-1, -1), 6), ('RIGHTPADDING', (0, 0), (-1, -1), 6),
        ('TOPPADDING', (0, 0), (-1, -1), 5), ('BOTTOMPADDING', (0, 0), (-1, -1), 5),
    ]))
    story.append(t)
    story.append(Spacer(1, 6))


def read(name):
    with (R / name).open(encoding='utf-8-sig', newline='') as f:
        return list(csv.DictReader(f))


def num(value):
    return f'{float(value):,.0f}'.replace(',', ' ') if value not in (None, '') else '—'


def stack(value):
    return ' + '.join(json.loads(value))


page('Зарплаты и навыки\nв Data Lakehouse')
p('Вариант: <b>Java-разработчики</b>. Условие сохранено из ДЗ 3: название содержит java без учёта регистра, роль равна «Программист, разработчик».')
h('Архитектура и результат запуска')
p('CSV → Bronze (Iceberg, строки) → Silver (PySpark, типизация и очистка) → Gold (PySpark, навыки / пары / тройки). Каталог PyIceberg хранится в SQLite; файлы данных всех таблиц имеют формат Parquet. Вычисления выполнены локальным Spark с двумя потоками в Docker.')
table(['Показатель', 'Результат'], [
    ['Исходные ИТ-вакансии / Bronze', num(m['bronze_rows'])],
    ['Java-сегмент / Silver', num(m['silver_rows'])],
    ['Карантин структурно некорректных записей', m['quarantined_rows']],
    ['Пригодные зарплаты «на руки»', num(m['salary_rows'])],
    ['Вакансии без навыков', num(m['no_skills'])],
    ['Группы навыков в Gold', num(m['gold_rows'])],
    ['Полный расчёт, секунд', m['elapsed_seconds']],
    ['Независимая проверка артефактов', f"{sum(v['checks'].values())} / {len(v['checks'])}"],
], [.69, .31])
h('Происхождение данных')
p(f"Источник: rustfs-data/it_vacancies_2024.csv. Размер: {num(m['source']['bytes'])} байт. SHA-256 исходного CSV:", 'small')
p(m['source']['sha256'][:32] + '<br/>' + m['source']['sha256'][32:], 'small')
p('Результаты основаны на собственном запуске; контрольные таблицы взяты из локального проекта java-vacancy-analysis. Их копии и исходный алгоритм ДЗ 3 находятся в baseline/.', 'small')

page('Очистка и качество данных')
h('Bronze и Silver')
p('CSV читается с явно строковой схемой, поддержкой многострочных полей и CSV-экранирования. После записи Parquet файлы регистрируются в Iceberg через PyIceberg add_files. Все колонки Bronze остаются строками. Silver содержит даты, числовые границы зарплат, логический gross и отсортированный массив уникальных навыков. Выполняется скрытое партиционирование Iceberg month(published_at).')
descriptions = [
    ('required_fields', 'Непустые ID и название', 'Сохранить идентифицируемость вакансии'),
    ('publication_date', 'Дата распознана и не позже даты проверки', 'Исключить неверные месячные партиции'),
    ('normalized_skills', 'В массиве нет пустых строк и дублей', 'Не завышать частоты стеков'),
    ('salary_numeric', 'Непустые границы преобразуются в число', 'Различить ошибку числа и пропуск'),
    ('salary_bounds', 'Конечные неотрицательные границы, from ≤ to', 'Не усреднять перевёрнутые интервалы'),
    ('salary_currency_and_gross', 'Для указанной зарплаты известны RUB/RUR и gross', 'Не смешивать валюты и налоговые режимы'),
    ('salary_range', 'Известная net-зарплата от 10 000 до 2 000 000', 'Отсечь аномалии масштаба и выбросы'),
]
table(['Проверка', 'Зачем нужна', 'Нарушений'], [[rule, reason, m['quality']['dq_' + key]] for key, rule, reason in descriptions], [.38, .47, .15])
p('Числа нарушений независимы: одна запись может нарушать несколько правил. Карантин применяется к обязательным полям, дате и корректности массива. Некорректная или неподходящая зарплата заменяется NULL, сама вакансия сохраняется в счётчике востребованности. Пустой список навыков допускается, но не порождает стеки.', 'small')
h('Правило зарплаты')
p('Оценка на вакансию: середина диапазона при двух границах; единственная граница при одностороннем диапазоне. Для gross=true применяется фиксированный коэффициент 0,87; для gross=false сумма сохраняется. Это явно выбранная учебная модель пересчёта для набора 2024 года. Валютные зарплаты не конвертируются без исторических курсов и не участвуют в рублёвых медианах.')
p(f"Дополнительная проверка уникальности ID: обнаружено дублированных ID {m['duplicate_ids']}. Дата отсечения: {m['as_of']}.", 'small')

def frequency_table(size):
    rows = read(f'top10_frequency_hw3_{size}.csv')
    table(['Стек', 'Все вакансии', 'С зарплатой', 'Медиана net, ₽'],
          [[stack(x['skills']), num(x['vacancy_count']), num(x['salary_count']), num(x['median_salary'])] for x in rows], [.51, .16, .15, .18])


page('Топ-10 навыков и пар')
p('Ранжирование по числу всех вакансий; при равенстве - по названию стека. Медиана точная (Spark percentile), пропуски зарплаты не учитываются. Версия hw3: медиана показывается начиная с 30 известных зарплат.')
h('Одиночные навыки')
frequency_table(1)
h('Пары навыков')
frequency_table(2)

page('Тройки и сверка с ДЗ 3')
h('Топ-10 троек по востребованности')
frequency_table(3)
h('Проверка исходной методики ДЗ 3')
rows = []
for size in ('1', '2', '3'):
    demand = m['hw3_frequency_comparison'][size]
    salary = m['hw3_salary_comparison'][size]
    rows.append([size, num(demand['groups']), demand['mismatches'], num(salary['expected_groups']), salary['mismatches']])
table(['Размер стека', 'Частотных групп', 'Расхождений', 'Зарплатных групп', 'Расхождений'], rows, [.15, .23, .18, .24, .20])
p('Независимо проверены все группы частот и все опубликованные зарплатные группы ДЗ 3. Для зарплат старый алгоритм воспроизведён в Spark: только RUR, исходная сумма без пересчёта gross, хотя бы 5 известных зарплат, без нового ограничения диапазона. Топ-10 одиночных навыков, пар и троек по старой зарплате сохранены в hw3_salary_top10_1/2/3.csv.')
p('Изменения новой витрины объясняются методикой: net вместо исходных сумм; маскирование аномальных зарплат; пороги 30 и 10 вместо фактического порога 5 в ДЗ 3; vacancy_count считает все вакансии, salary_count - только подходящие зарплаты. Поэтому старая vacancy_count из зарплатной таблицы сопоставляется с salary_count воспроизводимого расчёта.', 'small')
methodology = read('hw3_methodology_comparison.csv')
examples = [next(x for x in methodology if int(x['stack_size']) == size) for size in (1, 2)]
p('Примеры изменения методики: ' + '; '.join(
    f"{escape(stack(x['skills']))}: исходная медиана {num(x['hw3_original_median'])} ₽, новая net {num(x['median_salary'])} ₽; зарплат {num(x['hw3_salary_count'])} → {num(x['salary_count'])}"
    for x in examples) + '. Точные значения и все остальные группы приведены в hw3_methodology_comparison.csv.', 'small')

page('Снапшоты и новые медианы')
c = m['versions_comparison']
p('Первая запись Gold помечена тегом hw3 через PyIceberg manage_snapshots. Затем та же таблица перезаписана с порогом 10. Старая версия прочитана прямым запросом Spark SQL VERSION AS OF \'hw3\' и отдельно проверена сканированием PyIceberg по ID снапшота из тега.')
snapshots = read('snapshots.csv')
table(['Snapshot ID', 'Операция', 'Время UTC'], [[x['snapshot_id'], x['operation'], x['committed_at']] for x in snapshots], [.43, .22, .35])
table(['Сравнение версий', 'Результат'], [
    ['Строк в hw3 / новой версии', f"{num(c['rows_hw3'])} / {num(c['rows_current'])}"],
    ['Новые опубликованные медианы', num(c['newly_visible_medians'])],
    ['Изменившиеся прежние медианы', c['changed_existing_medians']],
    ['Изменившиеся частоты / числа зарплат', c['changed_counts']],
    ['Строк hw3 при чтении PyIceberg', num(c['pyiceberg_tag_rows'])],
], [.7, .3])
h('Примеры медиан, появившихся после снижения порога')
new = read('newly_visible_medians.csv')[:8]
table(['Стек', 'Известных зарплат', 'Новая медиана, ₽'],
      [[stack(x['skills']), x['salary_count'], num(x['median_threshold10'])] for x in new], [.62, .19, .19])
p('Тег hw3 обозначает версию новой витрины с порогом 30, сверенную с ДЗ 3, а не побитовую копию старой методики. Новые медианы появляются ровно у групп с 10-29 известными зарплатами. Файлы snapshots.csv, history.csv и refs.csv содержат полный вывод метаданных.', 'small')

page('Усложнение и воспроизводимость')
h('Прямая работа из Spark SQL')
p('Выбрано усложнение: запросы Iceberg напрямую из Spark SQL. Оно позволяет обрабатывать таблицы без выгрузки Bronze на драйвер и проверять time travel тем же движком, который выполняет расчёт. PyIceberg SqlCatalog и Spark JdbcCatalog используют общий SQLite-каталог с именем lake. Подключены Iceberg Spark runtime 1.10.0 и SQLite JDBC 3.50.3.0.')
p('Подтверждения запуска: Spark читает lake.bronze.vacancies и lake.silver.vacancies, строит Gold, читает текущую версию и VERSION AS OF \'hw3\', запрашивает snapshots, history, refs и partitions. Все результаты сохранены в results/, полный вывод - logs/run.log.')
h('Технические решения')
p('Выявлены блокировка SQLite и устаревший вид каталога в JDBC-пуле. Каталог переведён в WAL с ожиданием до 60 секунд; после коммитов PyIceberg создаётся свежий SQL-сеанс с новым пулом, без перезапуска SparkContext. Исправление проверено междвижковым тестом записи, чтения и time travel; итоговый расчёт повторён с нуля. Неудачные прогоны сохранены отдельно. Java 17 и Spark 3.5 закреплены; комбинации строятся нативными операциями Spark по индексам i &lt; j &lt; k, без Python UDF.')
h('Как повторить и что сдавать')
p('Из каталога проекта запустить powershell -File scripts/run.ps1. Путь исходного CSV задаётся параметром -Source. Для нового расчёта нужен пустой каталог lakehouse: программа защищает существующую историю от случайной перезаписи. Другой запуск можно направить в новый --root.')
p('Комплект сдачи: исходный код, baseline/, results/, logs/, этот PDF и output/hw6_iceberg_tables.zip. Архив содержит SQLite, метаданные Iceberg, Parquet всех трёх слоёв и обе версии Gold. После распаковки каталог должен быть смонтирован в /app: абсолютные file:///app URI в манифестах сохраняют работоспособность. Контрольные суммы файлов включены в CONTENTS.json архива.')
p('Репозиторий: <link href="https://github.com/tayamaken/iceberg-salary-lakehouse" color="#007f85">github.com/tayamaken/iceberg-salary-lakehouse</link>.<br/>Архив таблиц и контрольные суммы: <link href="https://github.com/tayamaken/iceberg-salary-lakehouse/releases/tag/v1.0.0" color="#007f85">GitHub Release v1.0.0</link>. Распакованная копия архива прошла 21 проверку. Исходный CSV не дублируется; все его строки есть в Bronze. Отправка в учебную систему не выполнялась.', 'small')
h('Документация и версии')
p('PyIceberg SQL catalog: https://py.iceberg.apache.org/configuration/<br/>Iceberg Spark queries: https://iceberg.apache.org/docs/1.10.0/spark-queries/<br/>Iceberg JDBC: https://iceberg.apache.org/docs/1.10.0/jdbc/', 'small')
p('Зависимости запуска: ' + ', '.join(f'{k} {val}' for k, val in m['versions'].items()) + '. Версии остальных пакетов закреплены в requirements.txt.', 'small')


def footer(canvas, doc):
    canvas.setStrokeColor(colors.HexColor('#d2dee4'))
    canvas.line(18 * mm, 16 * mm, A4[0] - 18 * mm, 16 * mm)
    canvas.setFont('DejaVu', 7)
    canvas.setFillColor(GRAY)
    canvas.drawString(18 * mm, 11 * mm, 'JAVA / PYSPARK / APACHE ICEBERG')
    canvas.drawRightString(A4[0] - 18 * mm, 11 * mm, str(doc.page))


SimpleDocTemplate(str(OUT), pagesize=A4, rightMargin=18 * mm, leftMargin=18 * mm,
                  topMargin=17 * mm, bottomMargin=22 * mm, title='ДЗ 6. Data Lakehouse: Java-вакансии',
                  author='Лабораторная работа').build(story, onFirstPage=footer, onLaterPages=footer)
print(OUT)
