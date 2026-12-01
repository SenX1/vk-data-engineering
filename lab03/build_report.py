from pathlib import Path
import json,csv,statistics,textwrap,html,argparse
from reportlab.platypus import SimpleDocTemplate,Paragraph,Spacer,PageBreak,Table,TableStyle,Preformatted,Image
from reportlab.lib.styles import ParagraphStyle
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.lib import colors
from pypdf import PdfReader

ROOT=Path(__file__).parent
OUT=ROOT.parent.parent/'output/pdf';OUT.mkdir(parents=True,exist_ok=True)
pdfmetrics.registerFont(TTFont('T','C:/Windows/Fonts/times.ttf'))
pdfmetrics.registerFont(TTFont('TB','C:/Windows/Fonts/timesbd.ttf'))
pdfmetrics.registerFont(TTFont('A','C:/Windows/Fonts/arial.ttf'))
pdfmetrics.registerFontFamily('T',normal='T',bold='TB',italic='T',boldItalic='TB')
body=ParagraphStyle('Body',fontName='T',fontSize=10.4,leading=12.8,spaceAfter=6)
head=ParagraphStyle('Head',parent=body,fontName='TB',fontSize=11.4,leading=14,spaceBefore=6,spaceAfter=6)
title=ParagraphStyle('Title',parent=head,fontSize=14,leading=17,spaceBefore=0,spaceAfter=10)
cell=ParagraphStyle('Cell',parent=body,fontSize=9.6,leading=11.5,spaceAfter=0)
code=ParagraphStyle('Code',fontName='A',fontSize=8.1,leading=10.5,spaceAfter=7,leftIndent=7)
story=[]
def p(t):story.append(Paragraph(t,body))
def h(t):story.append(Paragraph(t,head))
def c(t):
    lines=[]
    for line in t.splitlines():lines+=textwrap.wrap(line,102,replace_whitespace=False,drop_whitespace=False) or ['']
    story.append(Preformatted('\n'.join(lines),code))
def page(t):
    if story:story.append(PageBreak())
    story.append(Paragraph(t,title))
def table(rows,widths):
    data=[[Paragraph(str(v),cell) for v in row] for row in rows]
    t=Table(data,colWidths=widths,hAlign='LEFT',repeatRows=1)
    t.setStyle(TableStyle([('GRID',(0,0),(-1,-1),.4,colors.black),('VALIGN',(0,0),(-1,-1),'TOP'),('LEFTPADDING',(0,0),(-1,-1),5),('RIGHTPADDING',(0,0),(-1,-1),5),('TOPPADDING',(0,0),(-1,-1),5),('BOTTOMPADDING',(0,0),(-1,-1),5)]))
    story.append(t);story.append(Spacer(1,7))
def num(x):return f'{x:,.0f}'.replace(',',' ')
def signed(x):return ('+' if x>0 else '')+num(x)
def label(sk):return html.escape(' + '.join(sk))
def read(name):return json.loads((ROOT/name).read_text(encoding='utf-8'))
data=read('results/analysis.json');bench=read('evidence/benchmark.json');verify=read('evidence/verification.json');mr=read('evidence/mapreduce.json');prep=read('evidence/preparation.json');analytics=read('evidence/analysis-verification.json');failure=read('evidence/mapreduce-failure.json')
assert len(bench)==9 and analytics['all_passed'] and failure['mapper_retries']==1
assert all(verify[str(k)]['differences']==0 for k in (1,2,3))

page('Лабораторная работа 3. Технология MapReduce')
p('Вагин Арсений Антонович<br/>Группа ИИИ-3-ИнжДан-4-14<br/>Вариант 5, программист, разработчик на PHP')
h('1. Данные и выбор варианта')
p('В работе нужно посчитать частоты навыков, пар и троек двумя независимыми способами, сравнить время и память, а затем посмотреть различия зарплат и востребованности навыков в трёх регионах. Я использовал собственный MapReduce на четырёх процессах Python и SQL в DuckDB, оба способа читают один исходный объект из RustFS.')
p(f'Хранилище повторно использовано из второй лабораторной, оно работает через Docker и содержит четыре папки-диска. В требуемом бакете hh-lake лежит исходный CSV размером {num(prep["raw_bytes"])} байта и отдельный файл PHP-вакансий размером {num(prep["segment_bytes"])} байта. Исходный набор содержит 229 388 строк, из них моему условию соответствуют 5381, у 4379 заполнены навыки.')
c('s3://hh-lake/php/it_vacancies_2024.csv\ns3://hh-lake/php/php_vacancies.csv\n\n$ python prepare.py --input ".../it_vacancies_2024.csv"\n"all_rows": 229388\n"php_rows": 5381\n"segment_bytes": 1031272')
p('Вакансия включается в вариант, если её роль равна «Программист, разработчик», а название содержит PHP как отдельное обозначение языка, также допускается номер версии. Одного упоминания PHP в описании или навыках недостаточно, иначе в выборку могут попасть вакансии других направлений. Условие написано отдельно в Python и SQL, строки с другими ролями исключены.')
c("WHERE role = 'Программист, разработчик'\n  AND regexp_matches(lower(name),\n    '(^|[^a-zа-яё0-9])php([0-9]+(\\.[0-9]+)*)?([^a-zа-яё0-9]|$)')")
p('Навыки разделяются по точке с запятой, приводятся к нижнему регистру и очищаются от пробелов по краям. Повтор одного навыка внутри вакансии учитывается один раз, порядок навыков не влияет на пару или тройку. Названия вроде php и php7 не объединяются, это отдельные значения исходного набора.')
h('2. Число навыков и комбинаций')
rows=[['Размер набора','Уникальных наборов','Всего появлений','Расхождений с SQL']]
for k in (1,2,3):
    v=verify[str(k)];rows.append([str(k),num(v['unique']),num(v['occurrences']),v['differences']])
table(rows,[115,133,132,127])
p('У одной вакансии с m разными навыками получается m отдельных навыков, m(m−1)/2 пар и m(m−1)(m−2)/6 троек. Например, шесть навыков дают 6 одиночных значений, 15 пар и 20 троек, поэтому промежуточных результатов становится гораздо больше, чем исходных вакансий. В работе сумма сочетаний по всем вакансиям совпала с суммой частот для каждого размера набора.')

page('Реализация, проверка и профилирование')
h('3. Как выполнены расчёты')
p('MapReduce читает CSV потоком из S3, собирает чанки по 512 строк и передаёт их четырём процессам. Маппер фильтрует вакансии и формирует локальный счётчик с ключом из размера набора и названий навыков, затем основной процесс группирует одинаковые ключи и складывает значения. Всего обработано 449 чанков, одновременно ожидается не более восьми, поэтому исходный файл целиком в память Python не загружается.')
p('DuckDB читает тот же объект напрямую через модуль httpfs и S3-подключение. В SQL навыки преобразуются в отсортированный список без повторов, затем перебираются индексы i, j и k с условиями i &lt; j &lt; k, после чего GROUP BY считает частоты. Полные запросы сохранены в filter.sql и frequencies.sql.')
p('Сравнены все строки трёх таблиц, включая названия наборов и частоты, файлы обоих методов совпали даже побайтно. Шесть проверенных таблиц сохранены в hh-lake по пути php/results/mapreduce/skills_1.csv и аналогичным путям для размеров 2 и 3, а также для duckdb.')
c('$ python verify.py\n1: unique=953, occurrences=31831, differences=0\n2: unique=15915, occurrences=135356, differences=0\n3: unique=127462, occurrences=472067, differences=0\nSaved six verified result tables to s3://hh-lake/php/results/')
h('4. Время и пиковая память')
p('Каждый способ запущен три раза в новом процессе, основные методы чередовались. Время включает запуск, чтение из S3, расчёт и сохранение таблиц. Каждые 20 мс измерялась сумма RSS основного процесса и его дочерних процессов, общие страницы памяти могут учитываться несколько раз. Память сервера RustFS не включена, кэши между запусками не очищались, входной CSV у всех методов одинаковый.')
rows=[['Метод','Запуск','Время, с','Пик памяти, МБ']]
names={'mapreduce':'MapReduce','duckdb':'DuckDB, все столбцы','duckdb-optimized':'DuckDB, нужные столбцы'}
for row in bench:rows.append([names[row['method']],row['attempt'],str(row['seconds']),str(row['peak_rss_mb'])])
table(rows,[230,60,95,122])
med={m:{'time':statistics.median(r['seconds'] for r in bench if r['method']==m),'memory':statistics.median(r['peak_rss_mb'] for r in bench if r['method']==m)} for m in names}
improve=(1-med['duckdb-optimized']['memory']/med['duckdb']['memory'])*100
p(f'Медианное время MapReduce составило {med["mapreduce"]["time"]:.2f} с, а исходного DuckDB {med["duckdb"]["time"]:.2f} с. SQL оказался быстрее на этом наборе, но исходный вариант сохранял все 23 столбца, включая длинные описания. Для бонусной оптимизации я оставил только девять нужных столбцов, медианный пик снизился с {med["duckdb"]["memory"]:.0f} до {med["duckdb-optimized"]["memory"]:.0f} МБ, примерно на {improve:.1f}%, время составило {med["duckdb-optimized"]["time"]:.2f} с. Три дополнительных запуска сделаны после основной серии, оптимизированные таблицы полностью совпали с MapReduce.')
h('5. Повтор после ошибки маппера')
p('В одной map-задаче искусственно вызвано исключение до возврата результата, её чанк был обработан повторно, а в общий счётчик попал только успешный ответ. В журнале mapper_retries = 1, все три таблицы совпали с обычным запуском. Это проверка повтора задачи после ошибки, аварийное завершение процесса отдельно не моделировалось.')

def effects(k,direction):
    rows=[['Набор<br/>(частота)','База<br/>(частота)','Число<br/>зарплат','Медиана,<br/>руб.','Медиана<br/>базы, руб.','Разница,<br/>руб.']]
    for v in data['effects'][str(k)][direction][:3]:
        rows.append([label(v['skills'])+'<br/>('+num(v['all_vacancies'])+')',label(v['base_skills'])+'<br/>('+num(v['base_all_vacancies'])+')',v['salary_vacancies'],num(v['median']),num(v['base_median']),signed(v['delta_rub'])])
    table(rows,[140,105,42,73,73,74])

page('Связь пар навыков с зарплатой')
h('6. Правила сравнения')
p('В частотах участвуют все 5381 вакансия варианта, но для зарплатного сравнения оставлены только предложения в рублях с gross=false, то есть с суммой на руки. Таких строк 2529, их общая медиана равна 150 000 рублей. У 2318 строк нет подходящей рублёвой валюты, включая незаполненные зарплаты, ещё 534 исключены из-за условия о налогах.')
p('Если указаны обе границы зарплаты, берётся их среднее, если только одна, берётся она. Среди подходящих строк 1303 имеют две границы и 1226 одну, поэтому полученная величина описывает предложение работодателя с оговоркой о неполных диапазонах, а не фактическую выплаченную зарплату.')
p('Для пары базой выбран более частый отдельный навык из неё, для тройки более частая составляющая пара. Частоты базы считаются по всем вакансиям варианта, при равенстве используется алфавитный порядок. Разница равна медиане комбинации минус медиана всей группы базы, в каждой зарплатной группе должно быть не меньше 30 наблюдений. Ниже показаны по три наибольшие положительные и отрицательные разницы, полные таблицы сохранены в результатах.')
h('Пары с более высокой медианой')
effects(2,'positive')
h('Пары с более низкой медианой')
effects(2,'negative')
p('Например, для rabbitmq + sql медиана равна 262 500 рублей против 135 000 рублей у базы sql, разница составляет 127 500 рублей, или 94,44%. Базой выбран sql, потому что он встречается в 861 вакансии, а не более редкий навык пары. При этом медиана пары рассчитана по 41 подходящей зарплате, а не по всем 93 вакансиям с этой парой.')
p('У пары joomla cms + php медиана составляет 67 500 рублей, на 77 500 ниже базы php. Это может отражать более простые задачи поддержки сайтов, однако по одним названиям навыков такую причину доказать нельзя. Неожиданное снижение у docker + rest api тоже показывает, что наличие популярной технологии само по себе не определяет зарплату.')

page('Связь троек навыков с зарплатой')
h('7. Тройки с более высокой медианой')
effects(3,'positive')
h('Тройки с более низкой медианой')
effects(3,'negative')
p('У mysql + php7 + rabbitmq медиана равна 350 000 рублей против 200 000 рублей у более частой базы mysql + rabbitmq. Разница составляет 150 000 рублей, или 75%, при этом в зарплатной группе тройки 41 наблюдение. В других высоких результатах также встречается RabbitMQ, что может быть связано с более сложными backend-системами и требованиями к опыту.')
p('У docker + php + rest api медиана равна 115 000 рублей против 180 000 рублей у базы docker + php, разница составляет -65 000 рублей. У cms wordpress + mysql + php медиана равна 90 000 рублей, что на 55 000 ниже базы mysql + php. Такие результаты описывают конкретную выборку, а не означают, что изучение REST API или WordPress снижает зарплату человека.')
h('Как понимать эти различия')
p('Группа комбинации входит в группу базы, поэтому сравниваются пересекающиеся наборы вакансий, а не независимые группы с добавленным и отсутствующим навыком. На зарплату также влияют опыт, обязанности, компания и регион, эти факторы здесь не выравнивались. Следовательно, найденные положительные и отрицательные разницы показывают связь с составом вакансий, но не причинный эффект отдельного навыка.')
p('Частота и зарплатная медиана отвечают на разные вопросы, редкое сочетание может иметь высокую медиану, но встречаться всего в нескольких десятках предложений. Порог в 30 зарплат убирает самые малые группы, однако даже после него нельзя считать результат точной оценкой всего рынка. Навык php7 сохранён как самостоятельное название из данных, вывод не является рекомендацией выбирать конкретную версию PHP.')
h('Независимая проверка аналитики')
p('После расчёта на Python зарплаты и региональные показатели дополнительно проверены SQL-запросами к PHP-файлу из S3. Проверены общая медиана, количество подходящих зарплат, три региона, их популярные наборы и медианы всех комбинаций из итоговой зарплатной таблицы вместе с базами, все 88 проверок прошли.')
c('$ python verify_analysis.py\n"independent_sql_checks": 88\n"all_passed": true\n"php_rows": 5381\n"salary_rows": 2529\n"median": 150000.0')

page('Сравнение трёх регионов и выводы')
h('8. Региональные показатели')
p('Для сравнения выбраны Москва, Санкт-Петербург и Новосибирск, у них достаточно вакансий в PHP-сегменте. Количество вакансий считается по всем строкам региона, в том числе без навыков и зарплаты, а зарплатная медиана только по подходящим рублёвым суммам на руки. Регион берётся из поля area, он не обязательно совпадает с местом фактической работы, особенно у удалённых вакансий.')
rows=[['Регион','Всего<br/>вакансий','С подходящей<br/>зарплатой','Медиана,<br/>руб.','Доля с зарплатой']]
for r in data['regions']:rows.append([r['region'],r['vacancies'],r['salary_vacancies'],num(r['median']),f'{100*r["salary_vacancies"]/r["vacancies"]:.1f}%'])
table(rows,[140,80,100,90,97])
h('Наиболее частые навыки, пары и тройки')
rows=[['Регион','Размер','Самый частый набор','Вакансий','Доля']]
for r in data['regions']:
    for k in (1,2,3):
        v=r['top'][str(k)][0];rows.append([r['region'],k,label(v['skills']),v['vacancies'],str(v['share_percent'])+'%'])
table(rows,[120,45,230,60,52])
p('Медиана Москвы выше Санкт-Петербурга на 25 000 рублей, примерно на 16,7%, и выше Новосибирска на 35 000 рублей, то есть на 25%. При этом подходящая зарплата указана только у 41,1% московских вакансий, поэтому сравнение относится к открытым предложениям, а не ко всем работодателям региона.')
p('В Москве и Санкт-Петербурге лидирует пара mysql + php, но её доля различается, 35,21% и 43,6% соответственно. В Новосибирске немного чаще встречается git + php, 33,49%, а mysql + php имеет долю 31,16%. У троек Новосибирска есть равенство, git + laravel + php и git + mysql + php встречаются по 31 разу, первая показана по алфавитному правилу. Все частоты и медианы по регионам, включая пары и тройки, сохранены в CSV.')
h('Вывод')
p('Собственный MapReduce и DuckDB дали одинаковые результаты для всех трёх размеров набора. На этом объёме SQL оказался быстрее, а потоковая обработка с ограниченными чанками потребовала меньше памяти. Удаление лишних столбцов снизило память DuckDB без изменения ответа. Зарплатный анализ выявил заметные различия для сочетаний с RabbitMQ и CMS, но их следует объяснять через состав вакансий и проверять на более подробных данных.')
p('Исходные программы, SQL, полные результаты и журналы подготовлены в папке lab03. Репозиторий для публикации, github.com/SenX1/vk-data-engineering. В качестве материалов использованы условие задания и лекция 3 курса, все числа получены на локальных запусках.')

screens=ROOT/'screenshots'
if screens.exists():
    captions={'01-data':'Исходный CSV и отдельная выборка PHP-вакансий в бакете hh-lake.',
              '02-mapreduce':'Результаты MapReduce для отдельных навыков, пар и троек в хранилище.'}
    for i,shot in enumerate(sorted(screens.glob('*.png'))):
        if i % 2 == 0:page('Подтверждение выполнения в RustFS')
        p(captions.get(shot.stem,shot.stem.replace('_',' ')))
        im=Image(str(shot));im._restrictSize(507,300);story.append(im)
        story.append(Spacer(1,14))

def footer(can,doc):can.setFont('T',9);can.drawCentredString(297.64,24,str(doc.page))
parser=argparse.ArgumentParser();parser.add_argument('--output',type=Path,default=ROOT/'report.pdf')
dest=parser.parse_args().output;dest.parent.mkdir(exist_ok=True,parents=True)
doc=SimpleDocTemplate(str(dest),pagesize=(595.28,841.89),leftMargin=44,rightMargin=44,topMargin=34,bottomMargin=40,title='Лабораторная работа 3. MapReduce, вариант PHP',author='Вагин Арсений Антонович')
doc.build(story,onFirstPage=footer,onLaterPages=footer)
r=PdfReader(str(dest));print('Pages',len(r.pages))
for i,page in enumerate(r.pages):print(i+1,len(page.extract_text()))
assert len(r.pages)==5+(len(list(screens.glob('*.png')))+1)//2 if screens.exists() else len(r.pages)==5
print(dest)
