# Example for the python314torch runtime.
#   --runtime python314torch --handler torch_inference.handler
# Invoke it with --params_file and a file that contains, e.g.: {"x": [5.1, 3.5, 1.4, 0.2]}
import torch

# The model is prepared once, when the function is loaded. A real function would
# also include the trained weights in its code, and load them here.
torch.manual_seed(0)
model = torch.nn.Sequential(
    torch.nn.Linear(4, 64),
    torch.nn.ReLU(),
    torch.nn.Linear(64, 3),
    torch.nn.Softmax(dim=1),
)
model.eval()


def handler(params, context):
    x = torch.tensor([[float(v) for v in params["x"]]])
    with torch.inference_mode():
        return model(x)[0].tolist()
