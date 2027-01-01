# Machine Learning

These actions split a dataset, fit a model, score rows with it and measure the result. They use [polars-ds](https://github.com/abstractqqq/polars_ds_extension), so there is no extra Python environment to install.

| Action | What it does |
|---|---|
| [Random Split](#random-split) | Partition rows into named groups, typically train and test |
| [Train Model](#train-model) | Fit a regression or classification model |
| [Apply Model](#apply-model) | Add a prediction column using a trained model |
| [Evaluate Model](#evaluate-model) | Compare actual against predicted and compute metrics |

[Flowfile Lite](../../deployment/lite.md), the browser version, does not include them.

## The pipeline shape

![A customer-churn classification flow on the canvas: Read → Random Split (train / test) → Train Model and Wait For → Apply Model → Evaluate Model, wired end-to-end.](../../../assets/images/guides/ml/ml-pipeline-flow.png){ .ff-wide }

1. **Random Split** divides the rows into `train` and `test`.
2. **Train Model** fits a model on `train`.
3. **[Wait For](combine.md#wait-for)** holds `test` back until the model is ready.
4. **Apply Model** adds a prediction to each `test` row.
5. **Evaluate Model** compares the predictions with the actual values.

## ![Random Split](../../../assets/images/nodes/random_split.svg){ width="44" height="44" } Random Split

Divides the rows at random over named outputs. Each row goes to exactly one.

| Setting | Description |
|---|---|
| **Splits** | Up to ten names and percentages, which must add up to 100. Default `train` 80 and `test` 20. |
| **Seed** | Optional. The same number gives the same split every run. |

The split does not keep the class proportions of the target equal between the outputs.

## ![Train Model](../../../assets/images/nodes/train_model.svg){ width="44" height="44" } Train Model

Fits a model on the input rows. The rows pass through unchanged.

| Setting | Description |
|---|---|
| **Target column** | The column to predict. |
| **Feature columns** | The numeric columns to predict it from. |
| **Model type** | The algorithm. See below. |
| **Hyperparameters** | Depend on the model type. |
| **Publish to catalog** | Also stores the model in the catalog, for other flows. Off by default. |
| **Model name / tags** | For a published model. Publishing the same name again adds a version. |

### Algorithms

| Model type | Task | Output dtype | Notes |
|---|---|---|---|
| `linear_regression` | regression | `Float64` | Ordinary least squares. |
| `ridge_regression` | regression | `Float64` | L2 penalty. For correlated features. |
| `lasso_regression` | regression | `Float64` | L1 penalty. Sets some coefficients to zero. |
| `logistic_regression` | classification | `Int64` | Two classes. The target must hold the integers `0` and `1`. |
| `knn_classifier` | classification | `Int64` | Two classes. Stores the training rows in the model, so it is heavy on large data. |

An unpublished model is kept where the flow runs, like the data of any node. Running the node again replaces it. If it is gone, for example after a restart, Apply Model asks you to run Train Model again.

## ![Apply Model](../../../assets/images/nodes/apply_model.svg){ width="44" height="44" } Apply Model

Adds a prediction column, using a model from this flow or from the catalog.

| Setting | Description |
|---|---|
| **Source** | `Upstream` (default) uses a Train Model node in this flow. `Catalog` uses a published model. |
| **Upstream training node** | The Train Model node to use. |
| **Model name / version** | For `Catalog`. An empty version uses the latest active one. |
| **Output column** | Default `prediction`. |

The input must have every feature column the model was trained on. Predictions are `Float64` for regression and `Int64` for classification.

## ![Evaluate Model](../../../assets/images/nodes/evaluate_model.svg){ width="44" height="44" } Evaluate Model

Compares an actual column with a predicted one and returns a `metric`, `value` table. It works on any table that has both columns.

| Setting | Description |
|---|---|
| **Actual column** | The true values. |
| **Predicted column** | Default `prediction`. |
| **Task type** | `auto` (default), `regression` or `classification`. `auto` follows the Train Model node below, or uses regression without one. |
| **Upstream training node** | Optional. The Train Model node that `auto` follows. |

### Metrics

For `regression`:

| Metric | Meaning |
|---|---|
| `mae` | Mean absolute error. |
| `mse` | Mean squared error. |
| `rmse` | Root mean squared error. |
| `r2` | Coefficient of determination. 1.0 is perfect, 0.0 is the mean baseline. |
| `mape` | Mean absolute percentage error. Rows where actual is `0` are dropped from this metric only. |
| `n` | Row count after dropping nulls. |

For `classification`:

| Metric | Meaning |
|---|---|
| `accuracy` | Correct predictions / total. |
| `precision` | Macro-averaged across classes. |
| `recall` | Macro-averaged across classes. |
| `f1` | Macro-averaged F1. |
| `n_correct` | Raw count of correct predictions. |
| `n_total` | Total rows after dropping nulls. |

Rows with a null in either column are left out. Macro averages give every class the same weight.

## Starter templates

Under **Templates → Beginner**:

- **Customer Churn Classification**: logistic regression.
- **Customer Churn (KNN)**: the same data with the KNN classifier.
- **House Price Regression**: linear regression.

## In Python

```python
--8<-- "docs/examples/ml_pipeline.py:example"
```

- `train_model` returns the training rows. `read_model()` on that frame returns the fitted model, with its `features`, `params` and, for linear and logistic models, `coefficients` and `intercept`.
- `random_split` takes a mapping of name to percentage.
- To use a published model, pass `model_name=` and optionally `version=` to `apply_model` instead of `upstream=`.

---

[← Spatial](spatial.md) | [Next: Output Operations →](output.md)
