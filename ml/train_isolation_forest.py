import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler
from joblib import dump
from pathlib import Path

df = pd.read_csv(Path(__file__).parent.parent / "data" / "sample_historical.csv", parse_dates=["ts"])
df = df[df["metric"]=="pressure"].copy()
X = df[["value"]].values

scaler = StandardScaler()
Xn = scaler.fit_transform(X)

model = IsolationForest(n_estimators=100, contamination=0.02, random_state=42)
model.fit(Xn)

out_dir = Path(__file__).parent / "models"
out_dir.mkdir(exist_ok=True, parents=True)
dump({"scaler": scaler, "model": model}, out_dir / "isoforest_pressure.joblib")
print("Saved model to", out_dir / "isoforest_pressure.joblib")
