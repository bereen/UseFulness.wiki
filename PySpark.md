# Spark‐сессия
```{.python}
import os
from pyspark.sql import SparkSession

EXECUTOR_ENV = 'hdfs:///path/to/python/anaconda_2.4.4.tar.gz' # tar.gz file with python for executors
SPARK_ARCHIVE = 'hdfs:///path/to/lib/spark/sparkjars-2.4.4.zip'
 
os.environ["ARROW_LIBHDFS_DIR"] = "/usr/hdp/2.6.5.0-292/usr/lib"
os.environ['HADOOP_HOME'] = '/usr/hdp/current/hadoop-client/'
os.environ['JAVA_HOME'] = '/usr/lib/jvm/java-8-openjdk-amd64/'
os.environ['HADOOP_CONF_DIR'] = '/etc/hadoop/conf/'
os.environ['SPARK_HOME'] = '/opt/conda/lib/python3.7/site-packages/pyspark'
os.environ['PYSPARK_PYTHON'] = 'anaconda_2.4.4.tar.gz/bin/python3'
 
 
def start_spark(app_name: str, 
                driver_memory='12G',
                num_executors: int, 
                executor_memory='6G', 
                executor_cores=2, 
                queue='default', 
                additional_params: Dict[str, str] = None):
 
    
    spark_driver_host = os.getenv('HOST_IP')
    
    spark_session = (
        SparkSession
        .builder
        .appName(app_name)
        .master('yarn')
        .config('spark.driver.memory', driver_memory)
        .config('spark.driver.maxResultSize', driver_memory)
        .config('spark.driver.allowMultipleContexts', 'True')
        .config('spark.executor.cores', executor_cores)
        .config('spark.executor.memory', executor_memory)
        .config('spark.executor.memoryOverhead', '1G')
        .config('spark.dynamicAllocation.enabled', 'true')
        .config('spark.dynamicAllocation.maxExecutors', num_executors)
        .config("spark.dynamicAllocation.minExecutors", int(num_executors * 0.2))
        .config('spark.sql.broadcastTimeout', '36000')
        .config('spark.dynamicAllocation.cachedExecutorIdleTimeout', '1200s')
        .config('spark.driver.host', spark_driver_host)
        .config('spark.driver.bindAddress', '0.0.0.0')
        .config('spark.driver.extraLibraryPath', '/usr/hdp/2.6.5.0-292/hadoop/lib/native')
        .config('spark.driver.extraJavaOptions', '-Dhdp.version=current')
        .config('spark.debug.maxToStringFields', '50')
        .config('spark.yarn.queue', queue)
        .config('spark.yarn.dist.archives', EXECUTOR_ENV)
        .config('spark.yarn.archive', SPARK_ARCHIVE)
        .config('spark.yarn.am.extraJavaOptions', '-Dhdp.version=current')
        .config('spark.rpc.message.maxSize', '1024')
        .config('spark.sql.warehouse.dir', '/apps/hive/warehouse')
        .config('spark.sql.execution.pandas.respectSessionTimeZone', 'false')
        .config('spark.sql.orc.filterPushdown', 'true')
        .config('spark.sql.hive.convertMetastoreOrc', 'true')
        .config('spark.shuffle.service.enabled', 'true')
        .config('spark.hadoop.yarn.timeline-service.enabled', 'false')
        .config('spark.hadoop.yarn.client.failover-proxy-provider',
                'org.apache.hadoop.yarn.client.ConfiguredRMFailoverProxyProvider')
        .config('spark.serializer', 'org.apache.spark.serializer.KryoSerializer')
        .config('spark.kryoserializer.buffer.max', '1024m')
        .config('spark.executor.extraLibraryPath', '/usr/hdp/2.6.5.0-292/hadoop/lib/native')
        .config("spark.sql.shuffle.partitions", "1000")
        .config('spark.sql.parquet.writeLegacyFormat', 'true')
        .config("spark.jars", "hdfs:///share/lib/jar/postgresql-42.2.12.jar,hdfs:///share/lib/jar/ojdbc7.jar")
        .config("spark.port.maxRetries", '1000')
        .config("spark.shuffle.io.maxRetries", '1000')
    )
 
    if additional_params:
        for key, value in additional_params.items():
            spark_session = spark_session.config(key, value)
 
    spark = (
        spark_session
        .enableHiveSupport()
        .getOrCreate()
    )
    sc = spark.sparkContext
 
    return sc, spark
 
 
 
sc, spark = restart_spark(app_name='test-app')
spark.stop()
```
## пути до нужных компонент на кластере:
* **os.environ["ARROW_LIBHDFS_DIR"]** — директория до библиотеки Arrow, которая помогает при трансфере таблиц из pyspark в pandas и наоборот.
* **os.environ['HADOOP_HOME']** — директория до местоположения программы hadoop-client.
* **os.environ['JAVA_HOME']** — директория до места, где лежит Java. Spark — это удобный инструмент для описания бизнес-логики на Python, Scala или Java. Он переводит задачу вычисления на язык Java, и уже она выполняется на кластере.
* **os.environ['HADOOP_CONF_DIR']** — директория до местоположения конфигурации Hadoop.
* **os.environ['SPARK_HOME']** — директория до места, где лежит программа запуска Spark.
* **os.environ['PYSPARK_PYTHON']** — путь до интерпретатора Python, который будет использоваться на драйвере (driver) и исполнителях (executor).
<br>

## главные параметры Spark-сессии:
* **spark.app.name** — имя вашего Spark-приложения, чтобы искать приложение на кластере, смотреть логи и процесс вычислений.
* **spark.driver.memory** — количество оперативной памяти, выделенное драйверу.
* **spark.driver.maxResultSize** — максимальный объём объектов при операции действия, например таблицы или прочитанного файла на драйвере. Этот параметр обычно ставят равным spark.driver.memory.
* **spark.dynamicAllocation.maxExecutors** — максимальное количество исполнителей, необходимое, чтобы быстрее считать нашу задачу.
* **spark.executor.cores** — количество ядер, которые делают вычисления на исполнителях. Обычно ставят 1 или 2 — больше ядер не дают значительный прирост в скорости.
* **spark.executor.memory** — количество оперативной памяти, выделенное каждому исполнителю, количество которых указываем в spark.dynamicAllocation.maxExecutors.
* **spark.executor.maxResultSize** — максимальный объём объектов при операции действия, например таблицы или прочитанного файла на исполнителе. Этот параметр обычно ставят равным spark.executor.memory.
* **spark.executor.memoryOverhead** — некоторое количество памяти «на всякий случай», которая может понадобиться исполнителю, если он будет считать что-то тяжёлое и ему не хватит ассоциированной памяти (spark.executor.memory). Обычно ставят 6–10 процентов от spark.executor.memory.
* **spark.sql.shuffle.partitions** — количество партиций (частей) на которые будут распараллеливаться вычисления по умолчанию, чтобы распараллелить вычисления.
* **spark.yarn.queue** — очередь, в которой будут выполняться расчёты.
* **spark.dynamicAllocation.enabled** — настройка, которая помогает делиться с другими Spark-приложениями ресурсами, если на кластере их не хватает.
* **spark.yarn.dist.archives** — архив со Spark и нужными библиотеками для расчётов. При инициализации Spark-сессии этот архив посылается на каждый исполнитель и распаковывается, чтобы он смог запустить код, который пришлёт ему драйвер.
* spark.yarn.archive — архив с общими Spark-программами. Как и предыдущий архив, при инициализации Spark-сессии он посылается каждому исполнителю, чтобы он смог запустить код, который пришлёт ему драйвер.<br>

[Подробнее](https://spark.apache.org/docs/2.4.0/configuration.html)

## Нормальный вывод .show(3, False)
```{.python}
from IPython.core.display import HTML
display(HTML("<style>pre { white-space: pre !important;}</style"))
```
## Убрать логирование
```{.python}
spark.sparkContext.setLogLevel('OFF')
spark.sparkContext.getConf().getAll()
```

# Распределённые форматы файлов
Хранить большие объёмы данных в таких форматах как csv или excel крайне неэффективно.<br>
Самые популярные и часто используемые три формата: <b>avro, orс (optimized row columnar) и parquet</b>.
<br>Форматы можно разбить на два типа: <b>строковые и колоночные</b>.
* <b>Строковые (avro)</b><br>
Строки разных типов данных хранятся вместе в одном файле. Преимущество строковых форматов заключается в том, что в файл можно быстро добавить или модифицировать строку. Но с другой стороны, при чтении файла придётся прочитать все колонки в память, даже если в запросе их выбирается несколько.
Это приводит к тому, что чтение из файлов такого формата медленное, а запросы на выбор нескольких колонок из множества не оптимальны.
Эти форматы не оптимальны и с точки зрения хранения и компрессии, а для чтения требуется много оперативной памяти. Строковые форматы хорошо подходят для записи потоковых данных и для кейсов, где нужно читать все поля, например, для etl-задач дата-инженеров.
* <b>Колоночные (orc, parquet)</b><br>
В таком формате колонки хранятся в отдельных файлах, что позволяет оптимизировать хранение и существенно сжать файлы. Преимуществом такого формата является скорость при выполнении аналитических запросов с использованием нескольких столбцов. В этом случае не нужно читать все файлы — достаточно выбрать толко те, где хранятся запрашиваемые колонки. Колоночные форматы хорошо работают в таких базах данных, как Hive и Clickhouse.
# Как подобрать формат?
У каждого формата есть свои плюсы и минусы, и выбор зависит от кейса применения. Специфика анализа данных и обучения моделей заключается в том, что нужно оперировать таблицами разных типов и иногда внушительных размеров.
Довольно часто на вход модели нужно подавать определённые колонки со сгенерированными признаками. Поэтому, чтобы выбирать колонки быстро, а большие таблицы в распределённой файловой системе хранить оптимальным образом, лучше использовать orc.
<b>Parquet</b> - этот формат специально разработан для Spark и обеспечивает высокую скорость чтения и записи в рамках этого инструмента.

# Партиционирование DataFrame
 
***
<b>Партиционирование</b> — это способ перераспределить данные равномерно по исполнителям, тем самым оптимизировав нагрузку и ускорив процесс вычисления.
***
Репартиционировать данные можно методами repartition() и coalesce().
Количество партиций в DF
```
df.rdd.getNumPartitions()
```
Партиционировать можно на определённое число частей
```
df.repartition(5)
```
Можно по определённой колонке или набору колонок
```
df.repartition('date')
```
200 партиций — это настройка по умолчанию, которую можно менять при инициализации Spark-сессии.
<br>Репартиционируем таблицу на 5 частей по столбцу date
```
df.repartition(5, 'date')
```
Запись таблицы на диск
```
df.write.format('csv').mode('overwrite').save('datasets/df/df')
```
По сохранённому пути находится папка с именем таблицы, потому что партиционированная таблица представляет собой папку с отдельными файлами. В случае локального компьютера они будут лежать на одном жёстком диске, а в случае кластера будут рассредоточены согласно политике реплицирования кластера.
<br>Количество файлов равно числу, которое вы указывали в методе repartition(), а найти папку можно по пути, который указывали в методе save().

## [Бакетирование](https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.ml.feature.Bucketizer.html)
Бакетирование разбивает данные на части, количество которых задается пользователем. Вместо уникальных значений столбца бакетирование стремится разделить данные на равные части, где каждой части присваивается свой ключ на основе вычисления хэш-функции.

Сопоставляет столбец непрерывных объектов со столбцом сегментов объектов. Начиная с версии 3.0.0, [Bucketizer](https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.ml.feature.Bucketizer.html#pyspark.ml.feature.Bucketizer) можно сопоставлять несколько столбцов одновременно, установив параметр [inputCols](https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.ml.feature.Bucketizer.html#pyspark.ml.feature.Bucketizer.inputCols). Обратите внимание, что при установке обоих параметров [inputCol](https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.ml.feature.Bucketizer.html#pyspark.ml.feature.Bucketizer.inputCol) и [inputCols](https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.ml.feature.Bucketizer.html#pyspark.ml.feature.Bucketizer.inputCols) будет выдано исключение. [splits](https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.ml.feature.Bucketizer.html#pyspark.ml.feature.Bucketizer.splits) Параметр используется только для использования одного столбца, а [splitsArray](https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.ml.feature.Bucketizer.html#pyspark.ml.feature.Bucketizer.splitsArray) - для нескольких столбцов.
class pyspark.ml.feature.Bucketizer(*, splits: Optional[List[float]] = None, inputCol: Optional[str] = None, outputCol: Optional[str] = None, handleInvalid: str = 'error', splitsArray: Optional[List[List[float]]] = None, inputCols: Optional[List[str]] = None, outputCols: Optional[List[str]] = None)

### [В чем разница между партициями и бакетами](https://spark-school.ru/blog/partitioning-vs-bucketing/)
При использовании партицирования может произойти такое, что создастся много маленьких партиций с записями. А при использовании бакетирования вы сами ограничиваете это количество.
Категориальные значения лучше разбивать на партиции, а непрерывные на бакеты. Партиции можно также разбить на бакеты, а вот бакеты на партиции нельзя
<!--StartFragment-->
Партицирование (Partitioning) | Бакетирование (Bucketing)
-- | --
Распределяет данные по строкам | Делит данные на части
Количество партиций зависит от количества уникальных значений | Количество заранее задается
Подходит для категориальных значений | Подходит для непрерывных значений
Хранит данные статически и динамически | Хранит данные динамически
Выполнение будет быстрым при небольших размерах партиций | Операции map на бакетах будут быстрыми
Нет возможности хранить данные в отсортированном порядке для каждой партиции | Есть возможность хранить данные в отсортированном порядке для каждой бакета
Партиции могут быть разбиты на бакеты | Бакеты не могут быть разбиты на партиции

<!--EndFragment-->


# Операции записи и добавления
<b> .write()</b>
Простая запись файла состоит из четырёх методов:
* **write** означает, что вы записываете таблицу.
* **format('csv')** — указываете, в каком формате записать файл.
* **mode(_'overwrite'_)** — параметр режима записи. По умолчанию файл перезаписывается каждый раз при выполнении блока кода.
* **save()** — тут указывается путь, куда нужно записать результат.
```
df.write.format('csv').mode(*режим записи*).save(*путь куда записывать*)
```
Чтобы дозаписать данных в файл, нужно всего лишь поменять параметр mode()
```
df.write.format('csv').mode('append').save('dataseets/df/df')
```




# Планы запросов и оптимизатор Catalyst
планы вычислений <b>.explain(mode="extended")</b>
```
from pyspark.sql.functions import sum

aggregate = df.join(df2, df1.id == df2.q_id, "inner")
                 .where(df2.id == 2)
                 .groupBy("name", "price")
                 .agg(sum("rur_amt").alias("sum_rur")
) 
aggregate.explain(mode="extended") 
```
Планы запросов можно разделить на две категории: <b>логические и физические</b>.
* <b>Логические планы</b> — это перевод того, что хочет сделать программист или аналитик для Spark.
* <b>Физические планы</b> — это планы сбора и трансформации данных, которые оптимизированы с учётом того, как хранятся данные: на HDFS или другой используемой файловой системе.
<br>Физических планов несколько, и каждый из них имеет свою вычислительную стоимость. Когда процесс оптимизации заканчивается, Spark выбирает оптимальный физический план с наименьшей вычислительной стоимостью.



















# Оконные функции в DataFrame API
<font color = 'green'>Особенность оконных функций в том, что они выполняют вычисления для набора строк, объединённых по какому-либо признаку. Такой набор называют окном — отсюда и название функции.<br>
Оконные функции устроены немного иначе: для каждой строки, которую обработает функция, будет выведено одно число, однако при этом функция обработает и другие строки в окне вместе с текущей.<br>
Базовый синтаксис оконных функций в Spark состоит из методов:<br>
* **.partitionBy()** — метод, принимающий на вход колонку или несколько колонок для формирования раздела, внутри которого происходят вычисления.
* **.orderBy()** — метод сортировки, который применяется к каждому окну. Принимает на вход колонку и порядок, по которому сортировать строки: по убыванию или возрастанию.
* **.over()** — метод, который уточняет, по каким окнам нужно рассчитать статистику. Принимает на вход объект оконной функции.</font>

## Ранжирование
Самая базовая задача, которую можно выполнить с помощью оконных функций, — отсортировать элементы по убыванию или возрастанию внутри окна и назначить им соответствующие порядковые номера, или ранги.
```{.python}
# импортируем оконную функцию и модуль Spark Functions
from pyspark.sql.window import Window 
import pyspark.sql.functions as F

# создаём объект оконной функции
window = Window().partitionBy(['province']).orderBy(F.asc('date'))

# создаём колонку с рассчитанной статистикой по оконной функции
time_province = time_province.withColumn("rank", F.rank().over(window))

# выводим нужные колонки
time_province.select('date', 'province', 'rank').show()
```
## Значения со смещением (lag- прошлое, lead - будущее)
Иногда для расчётов необходимо получить предыдущее значение, например сумму продаж за вчерашний день или цену товара за прошлый период. Найти такое значение можно с помощью функции lag().<br>
С помощью функции lag() можно «сместить» строки не только на одно значение, но и на несколько.

```{.python} 
# импортируем оконную функцию и модуль Spark Functions
from pyspark.sql.window import Window 
import pyspark.sql.functions as F

# создаём объект оконной функции
window = Window().partitionBy(['province']).orderBy('date')

# создаём колонку с рассчитанной статистикой по оконной функции
timeprovinceWithLag = time_province.withColumn("confirmed_lag_7",F.lag("confirmed", 7).over(window))

# фильтруем данные
timeprovinceWithLag.filter(timeprovinceWithLag.date > '2020-03-01').show()
```
## Скользящее среднее и сумма с накоплением
Скользящие статистики часто используют для описания тренда явлений с большой изменчивостью: например, в финансовой сфере скользящее среднее могут использовать на графиках с ценами акций.
```{.python} 
# импортируем оконную функцию и модуль Spark Functions
from pyspark.sql.window import Window 
import pyspark.sql.functions as F

# создаём объект оконной функции
window = Window().partitionBy(['province']).orderBy('date').rowsBetween(-6, 0)

# создаём колонку с рассчитанной статистикой по оконной функции
timeprovinceWithRoll = time_province.withColumn("confirmed_roll_7", F.mean("confirmed").over(window))

# фильтруем данные
timeprovinceWithRoll.filter(timeprovinceWithLag.date > '2020-03-01').show()
```
## Расчёт суммы с накоплением
```{.python} 
# импортируем оконную функцию 
from pyspark.sql.window import Window 

# создаём объект оконной функции
window = Window().partitionBy(['province']).orderBy('date').rowsBetween(Window.unboundedPreceding,Window.currentRow)

# создаём колонку с рассчитаной статистикой по оконной функции
timeprovinceWithRoll = time_province.withColumn("cumulative_confirmed", F.mean("confirmed").over(window))

# фильтруем данные
timeprovinceWithRoll.filter(timeprovinceWithLag.date > '2020-03-01').show()
```
## Создание списка значений в строке
``` {.python}
(
    spark.table('tabName')
    .withColumn('NewColumnName', psf.collect_set(col('ColumnName'))
        .over(psw.Window
            .partitionBy('Columns')
            .orderBy('sampleColumnsSort')
            .rowsBetween(psw.Window.unboundedPreceding, 0)
        ) )
)
```
## Подсчет уникальных записей накопительно
по шагам:
1. Нумеруем записи последовательно с помощью `row_number()`
2. Оставляем только те записи, где `row_number()` == 1
3. Суммируем записи из пункта 2
``` {.python}
(
    spark.table('tabName')
    .withColumn('row_num', psf.row_number()
        .over(psw.Window
            .partitionBy('Columns')
            .orderBy('sampleColumnsSort')
        ) )
    .where(col('row_num')==1)
    .... agg or with column sum('row_num')
)
```

# Методы Действия в Spark
## .show(n)
Как и метод head() в pandas, show() выводит нужное количество строк в виде таблицы. Количество строк указывают в аргументе.
## .take(n)
Метод, который запускает вычисление всех трансформаций с DataFrame и возвращает n-ое количество строк.
## .toPandas()
Метод toPandas() позволяет перевести DataFrame из Spark в pandas. Метод запускает вычисление всего плана трансформаций и собирает результат в одну таблицу на драйвере. В результате создаётся датафрейм в pandas.<br>
Обратите внимание, что пользоваться методом toPandas() нужно осторожно. Он запускает вычисление всего плана трансформаций, и если попробовать вычислить результат, который весит больше, чем позволяют настройки Spark-сессии spark.driver.maxResultSize и spark.driver.memory, то Spark-приложение завершится по причине нехватки памяти. Так можно потерять результаты предыдущих расчётов, которые хранятся в оперативной памяти. 
## .collect()
Этот метод, унаследованный от RDD API, запускает вычисление всего плана трансформаций и собирает результат в одну таблицу на драйвере. В результате создаётся Python-список с объектами типа Row — внутренним типом данных Spark, который хранит значения строк.
## .count()
Этот метод, унаследованный от RDD API, запускает вычисление всего плана трансформаций и считает количество строк в таблице на драйвере.


# Методы трансформаций в Spark (ФУНКЦИИ)
## df.select()
Базовый метод трансформации, аналогичный оператору SELECT в SQL. Метод позволяет выбирать определённые колонки из DataFrame. Чаще всего в аргументе перечисляют названия нужных колонок, но иногда их передают списком.
## df.distinct()
Базовый метод трансформации, аналогичный оператору DISTINCT в SQL. Метод позволяет найти уникальные значения в колонке. Чтобы получить уникальные значения, нужно добавить операцию действия collect() или toPandas(). Выбор зависит от того, в каком инструменте вы будете работать — в Spark или pandas.
## df.withColumn('наименование столбца', как он строится)
Метод, который создаёт новую колонку. В таблице-примере появится новый столбец 
```{.pyhon}
...
import pyspark.sql.functions as psf
...
df2.withColumn('New_column', psf.col('old_column') + 1)
```
## withColumnRenamed()
Метод, который используют для переименования колонки. Новое имя указывают вторым в аргументе
## toDF()
Метод, который возвращает новый объект типа DataFrame. Его часто используют в случаях, когда нужно переименовать несколько колонок сразу. Метод withColumnRenamed() может переименовывать только одну колонку за вызов, и это бывает неудобно. Метод toDF() принимает на вход названия колонок и создаёт новую таблицу с новыми названиями. На вход нужно подать полный список с названиями колонок — в том же порядке, как и в таблице-источнике.
```{.pyhon}
...
df.toDF(*['row_id', 'grn', 'city', 'invoice', 'qid', 'customk']) 
```
## df.cast()
Метод аналогичен оператору CAST в SQL, который меняет тип данных в выбранной колонке на указанный.
## df.filter() & df.where()
Методы, которые отбирает данные по условию.
```{.pyhon}
...
df.where((psf.lit(1)==psf.lit(1)) # ставлю чтобы далее было проще работать с комментированием следующих условий
&(psf.col('row_id').isin(1, 2, 3))
&(psf.lower(psf.col('grn')).like('%aq%))
&(~psf.col('city').isin('MMon'))
)
```
[like(), rlike(), startswith(), endswith(), contains()...](https://spark.apache.org/docs/3.1.1/api/python/reference/pyspark.sql.html#dataframe-apis)
## df.orderBy()
Метод, аналогичный оператору ORDER BY в SQL. Метод сортирует таблицу по указанному полю. По умолчанию метод сортирует строки по возрастанию.
жно использовать функции **asc()** и **desc()** из модуля Spark Functions
```{.pyhon}
...
df.cases.orderBy(psf.desc('colName'))
```
## df.groupBy().agg()
Метод, аналогичный groupby() в pandas или оператору GROUP BY в SQL. Метод группирует таблицу по колонке или набору колонок.
```{.pyhon}
...
df.groupBy(psf.col('province'), psf.col('ghi')).agg(psf.countDistinct(psf.col('customer_global_rk')).alias('mau)
                                , psf.sum(psf.col('rur_amt')).alias('sum_rur)
                                , psf.avg(psf.col('rur_amt')).alias('avg_rur))
```
## df.join()
Метод аналогичен join() в pandas, который используют для объединения таблиц.
Метод  join() поддерживает все привычные типы объединений таблицы (inner (англ. «внутренний»), outer (англ. «внешний»), left, right, leftanti (исключить из левой таблицы записи правой таблицы)). [Подробнее ](https://spark.apache.org/docs/3.1.1/api/python/reference/api/pyspark.sql.DataFrame.join.html#pyspark.sql.DataFrame.join)
```{.pyhon}
...
df.cases.orderBy(psf.desc('colName')).alias('t1').join(
df2.select(
    col('customer_global_rk')
    , col('rur_amt'))
, [
(col('t1.customer_global_rk')==col('t2.customer_global_rk'))
&(col('t2.rur_amt')>=10000)
]
, 'inner')
```
## df.broadcast()
Представьте, что вам нужно соединить две таблицы. Размер первой — несколько миллионов строк, а второй — всего 100–200 строк. Такая задача потребует дополнительных ресурсов, которых вы могли не закладывать при инициализации Spark-приложения. Потребуется перемещать много данных из обеих таблиц по сети на исполнителей, и это может привести к ошибке в Spark-приложении и потере результатов вычислений.<br>
Метод broadcast() действует так: копирует таблицу меньшего размера на всех исполнителей в Spark-приложении. Это помогает оптимизировать процесс вычисления.
```{.pyhon}
...
df.join(psf.broadcast(df2), ['province','city'], 'left')
```
## df.dropDuplicates()
Метод, аналогичный drop_duplicates() в pandas. Он удаляет дубликаты в одном или нескольких столбцах.
```{.pyhon}
...
df.select('province', 'city').dropDuplicates(['province', 'city']).count()
```
## df.split()
Разбиваем строку по символу 
```
df.select(psf.split(col('strr'), '|')[0].alias('split_string') #в примере берем первую вхождение до символа '|', в случае отсутствия [0] на выводе будет список
```
## Отрезать символ из текстовой строки
`...psf.substring(col('columnName') , 1, 20)`, где 1 - момент с которого нужно отрезать, 20 - номер до какого символа нужно вырезать, т.е. выведит все, что находится между 1 и 20 символами.

## Посчитать количество символов в строке
`...psf.length(col("columnName"))` - выводим количество символов в строке.
## replace()
```
df = spark.createDataFrame([
    (10, 80, "Alice"),
    (5, None, "Bob"),
    (None, 10, "Tom"),
    (None, None, None)],
    schema=["age", "height", "name"])
```
На примере:
```
df.na.replace(10, 20).show()
+----+------+-----+
| age|height| name|
+----+------+-----+
|  20|    80|Alice|
|   5|  NULL|  Bob|
|NULL|    20|  Tom|
|NULL|  NULL| NULL|
+----+------+-----+
```
```
df.na.replace('Alice', None).show()
+----+------+----+
| age|height|name|
+----+------+----+
|  10|    80|NULL|
|   5|  NULL| Bob|
|NULL|    10| Tom|
|NULL|  NULL|NULL|
+----+------+----+
```
```
df.na.replace(['Alice', 'Bob'], ['A', 'B'], 'name').show()
+----+------+----+
| age|height|name|
+----+------+----+
|  10|    80|   A|
|   5|  NULL|   B|
|NULL|    10| Tom|
|NULL|  NULL|NULL|
+----+------+----+
```
Другой способ, в данном примере убираем специальные символы, заменяя их "_"
<br>Строка ввода: `Smith & Jones`
```
regexp_replace("First_Name", "[^a-zA-Z0-9]+", "_").alias("First_Name"),
```
<br>Строка вывода: `Smith_Jones`

## Задать индекс фрейма данных
Задайте индекс фрейма данных (метки строк), используя один или несколько существующих столбцов.

Задайте индекс фрейма данных (метки строк), используя один или несколько существующих столбцов или массивов (правильной длины). Индекс может заменить существующий индекс или расширить его.
https://spark.apache.org/docs/latest/api/python/reference/pyspark.pandas/api/pyspark.pandas.DataFrame.set_index.html
<br>DataFrame.set_index(keys: Union[Any, Tuple[Any, …], List[Union[Any, Tuple[Any, …]]]], drop: bool = True, append: bool = False, inplace: bool = False)
```
df = ps.DataFrame({'month': [1, 4, 7, 10],
                   'year': [2012, 2014, 2013, 2014],
                   'sale': [55, 40, 84, 31]},
                  columns=['month', 'year', 'sale'])

df.set_index('month')

df.set_index(['year', 'month'])
```

## Дата время
### выделяем из времени час, минуту, день и т.д.
```
from pyspark.sql import functions as F
df.withColumn("hour", F.date_trunc('hour',F.to_timestamp("timestamp","yyyy-MM-dd HH:mm:ss 'UTC'")))\
  .show(truncate=False)
df.withColumn("minute", F.date_trunc('minute',F.to_timestamp("timestamp","yyyy-MM-dd HH:mm:ss 'UTC'")))\
  .show(truncate=False)
```

Партицирование ([Partition](https://spark-school.ru/wiki/partition/)ing)	Бакетирование (Bucketing)
Распределяет данные по строкам	Делит данные на части
Количество партиций зависит от количества уникальных значений	Количество заранее задается
Подходит для категориальных значений	Подходит для непрерывных значений
Хранит данные статически и динамически	Хранит данные динамически
Выполнение будет быстрым при небольших размерах партиций	Операции map на бакетах будут быстрыми
Нет возможности хранить данные в отсортированном порядке для каждой партиции	Есть возможность хранить данные в отсортированном порядке для каждой бакета
Партиции могут быть разбиты на бакеты	Бакеты не могут быть разбиты на партиции

### Выделим день, год, месяц из даты
```
spark_df.select(
    year(col("date")).alias('year')
    , month(col("date")).alias('month')
    , dayofmonth(col("date")).alias('day')
).show()
```

### Добавить интервал времени
```df.withColumn('testing_time', df.testing_time + F.expr('INTERVAL 2 HOURS'))```

### Рассчитать разницу между датами в секундах
```
dates = [("1","2019-07-01 12:01:19.111"),
    ("2","2019-06-24 12:01:19.222"),
    ("3","2019-11-16 16:44:55.406"),
    ("4","2019-11-16 16:50:59.406")
    ]
df = spark.createDataFrame(data=dates, schema=["id","input_timestamp"])

from pyspark.sql.functions import *
(
df.withColumn('from_timestamp',to_timestamp(col('input_timestamp')))
  .withColumn('end_timestamp', current_timestamp())
  .withColumn('DiffInSeconds',unix_timestamp("end_timestamp") - unix_timestamp('from_timestamp'))
  .show(truncate=False)
)
```

### resample изменение временного ряда
https://spark.apache.org/docs/latest/api/python/reference/pyspark.pandas/api/pyspark.pandas.DataFrame.resample.html
<br>Удобный метод преобразования частоты и повторной выборки временных рядов. Объект должен иметь индекс, подобный datetime (пока поддерживается только DatetimeIndex), или вызывающий объект должен передать метку серии / индекса, подобного datetime, в on параметр keyword.
<br>Строка смещения или объект, представляющий целевое преобразование. В настоящее время поддерживаются следующие единицы измерения:{‘Y’, ‘A’, ‘M’, ‘D’, ‘H’, ‘T’, ‘MIN’, ‘S’}