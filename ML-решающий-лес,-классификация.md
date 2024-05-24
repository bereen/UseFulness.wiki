[Хорошая статья](https://habr.com/ru/articles/760444/)

# Метрики классификации
## F1-мера
Это среднее гармоническое полноты и точности. Единица в `F1` означает, что соотношение полноты и точности равно $1:1$.
Важно: когда полнота или точность близки к нулю, то к $0$ приближается и само среднее гармоническое.
Если положительный класс плохо прогнозируется по одной из шкал (`Recall` или `Precision`), то близкая к нулю `F1-мера` покажет, что прогноз класса 1 не удался.

## Метрика P4
Метрика `P4` изменяется в диапазоне от $0$ до $1$. Чем ближе значение метрики к $1$, тем лучше работает модель. Очевидно, что значение меры стремится к $0$, если хотя бы один из множителей в числителе становится равным нулю, т.е. когда модель теряет способность правильно распознавать положительные или отрицательные примеры.

## ROC-кривая (несбалансированная классификация)
`ROC-кривая`, или кривая ошибок (от англ. receiver operating characteristic, «характеристика работы приёмника»; термин пришёл из теории обработки сигналов).
Рассмотрим совместно `TPR` и `TNR` классификатора. `TPR` показывает, насколько хорошо модель классифицирует положительные примеры. Очевидно, что если все положительные примеры классифицированы правильно (т.е. число ложноотрицательных случаев равно $0$), то `TPR`= $1$. `TNR` показывает, насколько хорошо модель классифицирует отрицательные примеры. Очевидно, что если все отрицательные примеры классифицированы правильно (т.е. число ложноположительных случаев равно $0$), то `TPR`= $1$.
Таким образом, по отдельности `TPR` и `TNR` характеризуют способность модели распознавать только один из классов. Но их совместное использование помогает создать метрику, которая позволяет выбирать значение дискриминационного порога, который оптимально балансирует модель между способностью распознавать положительные и отрицательные примеры. Именно эта задача и решается с помощью `ROC-кривой`.
Для модели, которая всегда отвечает случайно, ROC-кривая выглядит как прямая, идущая из левого нижнего угла в верхний правый. Чем график выше, тем больше значение `TPR` и лучше качество модели.
`AUC-ROC` (от англ. Area Under Curve ROC, «площадь под ROC-кривой»). Это метрика качества, которая изменяется от $0$ до $1$. `AUC-ROC` случайной модели равна $0.5$.


<!--StartFragment-->
AUC | Оценка
-- | --
0.9 - 1 | Отличное
0.8 - 0.9 | Очень хорошее
0.7 - 0.8 | Хорошее
0.6 - 0.7 | Удовлетворительное
0.5 - 0.7 | Плохое

<!--EndFragment-->

## AUC-PR
https://loginom.ru/blog/classification-quality


# Кросс валдиация
Первая часть представляет собой обучающую модель, настройку параметров модели перекрестной проверки и сохранение;

Вторая часть - это модель загрузки и тестовая модель и получение рейтинга важности функции
```{.python}
# -*- coding:utf-8 -*-
 
Obtaining feature data ### and column
from pyspark.sql import SparkSession
 
spark = SparkSession.builder.appName("RF").enableHiveSupport().getOrCreate()
 
data = spark.sql("SELECT * FROM db.data where event_date >= '2019-06-21' and event_date <= '2019-06-23'")
 # Numeric null value processing
data = data.na.fill(value=0.0, subset=['column', ...])
 # Character null value treatment
data = data.na.fill(value='0', subset=['column', ...])
 
featureList = []
columns = data.columns
 # Take column wherein
featureList.extend(columns[21:-1])
 
 Wherein the processing ###
import pyspark.ml.feature as ft
 
 # Discrete feature processing
labelIndexer = ft.StringIndexer(inputCol="label", outputCol="indexedLabel", handleInvalid='skip')
data = labelIndexer.fit(data).transform(data)
e_localday_indexed = ft.StringIndexer(inputCol="e_localday", outputCol="indexedE_localday", handleInvalid='skip')
data = e_localday_indexed.fit(data).transform(data)
is_organic_indexed = ft.StringIndexer(inputCol="is_organic", outputCol="indexedIs_organic", handleInvalid='skip')
data = is_organic_indexed.fit(data).transform(data)
 
 # Label features reversal processing when viewing the results may be used to predict
labelConverter = ft.IndexToString(inputCol="indexedLabel", outputCol="predictedLabel")
 
 # Use VectorAssembler create a feature vector
featuresCreator = ft.VectorAssembler(inputCols=featureList, outputCol='features')
 
 ### Creating evaluator Create an estimator
import pyspark.ml.classification as cl
 
RFclassifier = cl.RandomForestClassifier(
    labelCol='indexedLabel')
 
 ### cross validation grid search Grid search parameters to obtain optimal super
import pyspark.ml.tuning as tune
 
grid = tune.ParamGridBuilder()\
    .addGrid(RFclassifier.maxDepth, [6, 8, 10]) \
    .addGrid(RFclassifier.numTrees, [20, 25, 30])\
    .addGrid(RFclassifier.featureSubsetStrategy, ['onethird', 'sqrt', 'log2'])\
    .build()
    
 Create a pipeline ### to create a pipe
from pyspark.ml import Pipeline
pipeline = Pipeline(stages=[featuresCreator])
data_transformer = pipeline.fit(data)
 
 ## model fitting and performance evaluation Fit the model & Model performance
 
 # Use BinaryClassificationEvaluator assess model performance
import pyspark.ml.evaluation as ev
 
 # Dichotomous evaluator
evaluator = ev.BinaryClassificationEvaluator(rawPredictionCol='probability', labelCol='indexedLabel')
 
 # 5 fold cross validation for
cv = tune.CrossValidator(
    estimator=RFclassifier, 
    estimatorParamMaps=grid, 
    evaluator=evaluator,
    numFolds=5
)
 
 # Fitting model
cvModel = cv.fit(data_transformer.transform(data))
 
 # Training model
prediction = cvModel.transform(data_transformer.transform(data))
 
#results = prediction.select("advertising_id", "prediction", "probability", "label")
 # See forecasts (first 10 rows)
#results.show(10)
 
 # Display the optimal parameter combination
parameters = [
    (
        [
            {key.name: paramValue} 
            for key, paramValue 
            in zip(
                params.keys(), 
                params.values())
        ], metric
    ) 
    for params, metric 
    in zip(
        cvModel.getEstimatorParamMaps(), 
        cvModel.avgMetrics
    )
]
 
print sorted(parameters, key=lambda el: el[1], reverse=True)[0]
 
 Save the model #
from pyspark.ml import PipelineModel
 
RFmodelPath = './model/rfModel'
cvModel.bestModel.write().overwrite().save(RFmodelPath)
```
Загрузите обученную модель и проверьте результаты на тестовом наборе данных

```{.python}
# -*- coding:utf-8 -*-
 
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("RF_test").enableHiveSupport().getOrCreate()
 
 
test_data = spark.sql("SELECT * FROM db.data where event_date >= '2019-06-24' and event_date <= '2019-06-28'")
 # As with training step
test_data = test_data.na.fill(value=0.0, subset=['column', ...])
test_data = test_data.na.fill(value='0', subset=['column', ...])
 
featureList = []
columns = test_data.columns
featureList.extend(columns[21:-1])
 
import pyspark.ml.feature as ft
 
labelIndexer = ft.StringIndexer(inputCol="label", outputCol="indexedLabel", handleInvalid='skip')
test_data = labelIndexer.fit(test_data).transform(test_data)
e_localday_indexed = ft.StringIndexer(inputCol="e_localday", outputCol="indexedE_localday", handleInvalid='skip')
test_data = e_localday_indexed.fit(test_data).transform(test_data)
is_organic_indexed = ft.StringIndexer(inputCol="is_organic", outputCol="indexedIs_organic", handleInvalid='skip')
test_data = is_organic_indexed.fit(test_data).transform(test_data)
 
featuresCreator = ft.VectorAssembler(inputCols=featureList, outputCol='features')
test_data = featuresCreator.transform(test_data)
 
from pyspark.ml.evaluation import BinaryClassificationEvaluator
evaluator = BinaryClassificationEvaluator().setLabelCol('indexedLabel')
 
 # Load the trained model
from pyspark.ml.classification import RandomForestClassificationModel
rf = RandomForestClassificationModel.load("/user/ai_data/zhangxin/model/rfModel")
 
 # View auc
print evaluator.evaluate(rf.transform(test_data))
 # View ap
print evaluator.evaluate(rf.transform(test_data), {evaluator.metricName: "areaUnderPR"})
 
 # Importance of access to various features in the model and print in reverse order according to their weights
features_important = rf.featureImportances
ks = list(features_important.indices)
vs = list(features_important.toArray())
 
features_important = tuple(features_important)
name_index = test_data.schema["features"].metadata["ml_attr"]["attrs"]
 
index_im = zip(ks, vs)
names = []
idxs = []
 
for it in name_index['numeric']:
    names.append(it['name'])
    idxs.append(it['idx'])
    
d = zip(names, idxs)
p = zip(index_im, d)
 
kv = {}
for fir, sec in p:
    kv[sec[0]] = fir[1]
kv
 
print sorted(kv.items(), 
       key=lambda el: el[1], 
       reverse=True)
 
 
```

<br>Смотрю<br>
https://stackoverflow.com/questions/32769573/how-to-cross-validate-randomforest-model
https://www.programmersought.com/article/94853069494/
<br>Поиск<br>
https://ya.ru/search/?text=pyspark+кроссвалидация+лес&lr=213


# Recall 
Recall (true positive rate) — это метрика, которая определяет количество истинно положительных меток класса среди всех меток класса, которые были определены как «положительный».

В русском языке для этого термина используется слово «полнота» или «чувствительность».

Эта метрика особенно важна, когда в поставленной задаче высока ошибка нераспознания положительного класса, например, при выставлении диагноза какой-либо смертельной болезни.

## Precision & Recall
<br>$Precision = TP / (TP + FP)$ и показывает долю объектов, названных нашей моделью положительными и при этом действительно являющимися положительными.
<br>$Recall = TP / (TP + FN)$ и показывает нам какую долю объектов положительного класса из всех объектов положительного класса нашел алгоритм.
```
истинно положительный ответ (TP)
истинно отрицательный ответ (TN)
ложноположительные ответы (FP)
ложноотрицательные ответы (FN)
```
Эти метрики адекватнее показывают качество модели, чем Accuracy, но имеют ряд недостатков. Например, вы можете изменять результат обоих меток просто двигая уровень отсечения по вероятности отношения к классу.
<br>`Recall` фокусируется на правильно классифицированных положительных объектах и пропущенных срабатываниях (ложноотрицательные результаты).
<br>`Recall` принимает значения в диапазоне от 0 до 1 (или от 0% до 100%). **Чем ближе значение Recall к 1** (или 100%), **тем лучше** модель справляется с задачей распознавания положительного класса.