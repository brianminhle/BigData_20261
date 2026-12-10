"""Predict the next observed five-minute count and compare to persistence."""

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import Window, functions as F


def forecast_examples(gold):
    window = Window.partitionBy('scope_id', 'cell_lat_min', 'cell_lon_min').orderBy('window_start')
    adjacent = (gold.withColumn('previous_time', F.lag('window_start').over(window))
                .withColumn('target_time', F.lead('window_start').over(window))
                .withColumn('previous_aircraft', F.lag('distinct_aircraft').over(window))
                .withColumn('target_aircraft', F.lead('distinct_aircraft').over(window)))
    complete = adjacent.where((F.col('previous_time') == F.col('window_start') - 300)
                              & (F.col('target_time') == F.col('window_start') + 300))
    return VectorAssembler(inputCols=['previous_aircraft', 'distinct_aircraft'], outputCol='features').transform(complete)


def train_forecast(examples, output):
    times = examples.select('target_time').distinct().approxQuantile('target_time', [0.8], 0.0)
    if not times:
        return {'status': 'insufficient_consecutive_windows'}
    cutoff = int(times[0])
    training = examples.where(F.col('target_time') < cutoff)
    testing = examples.where(F.col('target_time') >= cutoff)
    train_rows, test_rows = training.count(), testing.count()
    report = {'status': 'insufficient_train_or_test_rows', 'cutoff': cutoff,
              'training_rows': train_rows, 'test_rows': test_rows}
    if train_rows < 8 or test_rows < 2:
        return report

    model = LinearRegression(labelCol='target_aircraft', regParam=0.1).fit(training)
    predictions = model.transform(testing).withColumn('prediction', F.greatest(F.lit(0.0), F.col('prediction')))
    scores = predictions.agg(
        F.sqrt(F.avg(F.pow(F.col('target_aircraft') - F.col('prediction'), 2))).alias('rmse'),
        F.sqrt(F.avg(F.pow(F.col('target_aircraft') - F.col('distinct_aircraft'), 2))).alias('baseline_rmse')
    ).first()
    predictions.select('scope_id', 'cell_lat_min', 'cell_lon_min', 'target_time',
                       'target_aircraft', 'distinct_aircraft', 'prediction').write.parquet(output + '/density_predictions')
    model.write().save(output + '/density_model')
    return {**report, **scores.asDict(), 'status': 'evaluated'}
