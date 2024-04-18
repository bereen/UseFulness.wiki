<i>Подходит, когда небольшой набор данных, не требует разбиение на тестовую и обучающую выборки, так как в процессе обучения модели набор данных несколько раз делится на обучающую и тестовую. Задается параметрами.</i><br>
# CrossValidator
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