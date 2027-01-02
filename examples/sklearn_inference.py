# Example for the python314sklearn runtime.
#   --runtime python314sklearn --handler sklearn_inference.handler
# Invoke it with --params_file and a file that contains, e.g.: {"x": [5.1, 3.5, 1.4, 0.2]}
from sklearn.datasets import load_iris
from sklearn.linear_model import LogisticRegression

# The model is prepared once, when the function is loaded. A real function would
# rather include a trained model in its code, and load it here with joblib.
iris = load_iris()
model = LogisticRegression(max_iter=500).fit(iris.data, iris.target)


def handler(params, context):
    x = [float(v) for v in params["x"]]
    probabilities = model.predict_proba([x])[0]
    best = int(probabilities.argmax())
    return {"class": str(iris.target_names[best]), "probability": float(probabilities[best])}
