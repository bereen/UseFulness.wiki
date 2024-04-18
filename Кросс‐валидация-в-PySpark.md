<i>Подходит, когда небольшой набор данных, не требует разбиение на тестовую и обучающую выборки, так как в процессе обучения модели набор данных несколько раз делится на обучающую и тестовую. Задается параметрами.</i><br>

# [CrossValidator](https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.ml.tuning.CrossValidator.html)
С помощью кросс-валидации данные разделяются на N блоков, обучение происходит по N-1 блокам, а оставшийся блок уходит на валидационную выборку. После каждой итерации изменятся блок валидации.<br>
В PySpark кросс-валидация реализуется через $CrossValidator$. В нем нам нужно указать три аргумента:
1. `estimator` — модель $Machine Learning$, в нашем случае линейная регрессия;
2. `estimatorParamMaps` — алгоритм оптимизации гиперпараметров, в нашем случае $Grid Search$;
3. `evaluator` — метрика качества, в нашем случае $RegressionEvaluator$.

<br>Также можно указать в аргументах `numFolds` — количество блоков N (по умолчанию их 3). После указания значений этих аргументов вызывается метод `fit` для выполнения кросс-валидации. В Python это выглядит следующим образом:
``` {.python}
cv = CrossValidator(estimator=lin_reg,
                    estimatorParamMaps=grid_search,
                    evaluator=evaluator)
cv_model = cv.fit(train)
```
В Payspark
``` {.python}
class pyspark.ml.tuning.CrossValidator(*
, estimator: Optional[pyspark.ml.base.Estimator] = None
, estimatorParamMaps: Optional[List[ParamMap]] = None
, evaluator:Optional = None
, numFolds: int = 3
, seed: Optional[int] = None
, parallelism: int = 1
, collectSubModels: bool = False
, foldCol: str = '')
```
[Статья о библиотеке](https://spark.apache.org/docs/latest/api/python/_modules/pyspark/ml/tuning.html#CrossValidator), 
[evaluator:Optional](https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.ml.evaluation.Evaluator.html#pyspark.ml.evaluation.Evaluator)
``` {.python}
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.linalg import Vectors
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder, CrossValidatorModel
import tempfile
dataset = spark.createDataFrame(
    [(Vectors.dense([0.0]), 0.0),
     (Vectors.dense([0.4]), 1.0),
     (Vectors.dense([0.5]), 0.0),
     (Vectors.dense([0.6]), 1.0),
     (Vectors.dense([1.0]), 1.0)] * 10,
    ["features", "label"])
lr = LogisticRegression()
grid = ParamGridBuilder().addGrid(lr.maxIter, [0, 1]).build()
evaluator = BinaryClassificationEvaluator()
cv = CrossValidator(estimator=lr, estimatorParamMaps=grid, evaluator=evaluator,
    parallelism=2)
cvModel = cv.fit(dataset)
cvModel.getNumFolds()

cvModel.avgMetrics[0]

path = tempfile.mkdtemp()
model_path = path + "/model"
cvModel.write().save(model_path)
cvModelRead = CrossValidatorModel.read().load(model_path)
cvModelRead.avgMetrics

evaluator.evaluate(cvModel.transform(dataset))

evaluator.evaluate(cvModelRead.transform(dataset))

```
## Grid Search: оптимизация гиперпараметров
Одна из задач машинного обучения является подбор гиперпараметров, которые задает `Data Scientist` перед обучением. У каждого алгоритма $Machine Learning$ они свои. Однако подбирать их вручную утомительно и затратно, поэтому существуют специальные алгоритмы подбора. В PySpark встроен один из таких алгоритмов — `Grid Search`.<br>

`Grid search` есть не что иное, как комбинация из всех значений заданных гиперпараметров. Например, пусть имеется два гиперпараметра: первый может принимать 2 значения, а второй — 3. Тогда возможно всего 6 комбинаций:
``` {.python}
a = [1, 2]
b = [3, 4, 5]
grid_search = [(1,3), (1,4), (1,5),
               (2,3), (2,4), (2,5)] 
```
## Гиперпараметры линейной регрессии в PySpark
В модуле `MLlib` имеется класс `LinearRegression`, который отвечает за линейную регрессию. У него есть два основных гиперпараметра:
1. regParam;
2. elasticNetParam.<br>
Эти параметры задают вид регуляризации: $L1$ или $L2$. Единственное, что делает регуляризация — это добавляет ещё один параметр к целевой функции, а обучение остаётся тем же самым. Как известно, цель машинного обучения минимизировать целевую функцию. В линейной регрессии целевая функция — это сумма квадратов остатков $[1]$. Она определяется как: `RSS = sum((y_real - y_predicted)**2)`<br>
В L1-регуляризации к целевой функции добавляется сумма весов, и такая регуляризация называется Lasso. Выражается она так:
```
RSS = sum((y_real – y_predicted)**2)
lasso = RSS + theta * sum(W)
```
<br>В L2-регуляризации к целевой функции добавляется сумма квадратов весов, и такая регуляризация называется Ridge. Выражается она так:
```
RSS = sum((y_real – y_predicted)**2)
ridge = RSS + lambda * sum(W*W)
```
<br>Кроме того, эти два вида регуляризации можно соединить вместе, и такая регуляризация называется Elastic Net.
<br>В линейной регрессии без регуляризации предполагается, что коэффициенты регрессии (веса) могут равновероятно принимать любые значения. В $L1$ регуляризации предполагается, что эти коэффициенты распределены по закону Лапласа, в $L2$ — по закону Гаусса. И та, и другая регуляризация не даёт весам быть слишком большими, и, возможно, повысится обобщающая способность модели.

## Обобщенная формула для регуляризации в PySpark
В Python-библиотеке [Scikit-learn](https://bigdataschool.ru/wiki/scikit-learn) все виды регуляризации линейной регрессии разделены по соответствующим классам Lasso, Ridge и ElasticNet. Но в PySpark это реализовано в общем виде и зависит от гиперпарметров `regParam` и `elasticNetParam`. Выражается это так:
``` {.python}
L1 = W
L2 = W*W
reg = regParam * (elasticNetParam * L1 + (1 - elasticNetParam) * L2)
```
Таким образом, задавая определённые значения regParam и elasticNetParam, можно получить следующие результаты:
1. $regParam = 0$ — это линейная регрессия без регуляризации;
2. $regParam > 0, elasticNetParam = 0$ ведет к L2-регуляризация (Ridge);
3. $regParam > 0, elasticNetParam = 1$ ведет к L1-регуляризация (Lasso);
4. $regParam > 0, 0 < elasticNetParam < 1$ ведет к L1 + L2 (Elastic Net).





# Результаты кросс-валидации
Мы можем посмотреть модель с теми гиперпараметрами, которые показали наибольшую эффективность или, если быть точнее, наименьшее значение функции потерь. Для этого есть атрибут bestModel, который хранит информацию о лучшей модели.<br>
Мы можем посмотреть, например, на среднюю абсолютную ошибку:
``` {.python}
cv_model.bestModel.summary.meanAbsoluteError
# 145260.09296909513
```
А также извлечь параметры этой модели. Нас больше интересует параметры регуляризации:
``` {.python}
cv_model.bestModel.extractParamMap()
#
{
Param(parent='LinearRegression_b64ded0857c9', name='elasticNetParam', doc='the ElasticNet mixing parameter, in range [0, 1]. For alpha = 0, the penalty is an L2 penalty. For alpha = 1, it is an L1 penalty'): 1.0,
 Param(parent='LinearRegression_b64ded0857c9', name='regParam', doc='regularization parameter (>= 0)'): 0.1,
}
```
Как видим, лучшая модель имеет гиперпараметр elasticNetParam равный 1, а regParam — 0.1. Значения этих параметров показывают, что лучшая модель использует L1-регуляризацию (regParam > 0, elasticNetParam=1).
``` {.python}
```

[Хорошая статья](https://bigdataschool.ru/blog/linear-regression-in-pyspark.html)