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