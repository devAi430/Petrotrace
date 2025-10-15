import logging
import os
import pickle
from pathlib import Path
from typing import Dict, List, Optional, Tuple, Any
from dataclasses import dataclass
from datetime import datetime, timedelta

import pandas as pd
import numpy as np
from sklearn.ensemble import IsolationForest, RandomForestClassifier
from sklearn.preprocessing import StandardScaler, RobustScaler
from sklearn.model_selection import train_test_split, GridSearchCV
from sklearn.metrics import classification_report, confusion_matrix
from sklearn.cluster import DBSCAN
import joblib
from azure.ai.ml import MLClient
from azure.identity import DefaultAzureCredential
import mlflow
import mlflow.sklearn

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

@dataclass
class ModelConfig:
    """Configuration for ML models."""
    contamination_rate: float = 0.02
    n_estimators: int = 100
    random_state: int = 42
    test_size: float = 0.2
    cv_folds: int = 5
    enable_azure_ml: bool = os.getenv("ENABLE_AZURE_ML", "false").lower() == "true"
    azure_subscription_id: Optional[str] = os.getenv("AZURE_SUBSCRIPTION_ID")
    azure_resource_group: Optional[str] = os.getenv("AZURE_RESOURCE_GROUP")
    azure_workspace_name: Optional[str] = os.getenv("AZURE_WORKSPACE_NAME")

class FeatureEngineer:
    """Advanced feature engineering for time series anomaly detection."""
    
    @staticmethod
    def create_time_features(df: pd.DataFrame) -> pd.DataFrame:
        """Create time-based features."""
        df = df.copy()
        df['ts'] = pd.to_datetime(df['ts'])
        
        # Time-based features
        df['hour'] = df['ts'].dt.hour
        df['day_of_week'] = df['ts'].dt.dayofweek
        df['month'] = df['ts'].dt.month
        df['is_weekend'] = df['day_of_week'].isin([5, 6]).astype(int)
        df['is_business_hours'] = df['hour'].between(8, 17).astype(int)
        
        # Cyclical encoding
        df['hour_sin'] = np.sin(2 * np.pi * df['hour'] / 24)
        df['hour_cos'] = np.cos(2 * np.pi * df['hour'] / 24)
        df['day_sin'] = np.sin(2 * np.pi * df['day_of_week'] / 7)
        df['day_cos'] = np.cos(2 * np.pi * df['day_of_week'] / 7)
        
        return df
    
    @staticmethod
    def create_lag_features(df: pd.DataFrame, value_col: str = 'value', lags: List[int] = [1, 2, 3, 6, 12]) -> pd.DataFrame:
        """Create lag features for time series."""
        df = df.copy()
        df = df.sort_values('ts')
        
        for lag in lags:
            df[f'{value_col}_lag_{lag}'] = df.groupby(['site_id', 'asset_id', 'metric'])[value_col].shift(lag)
        
        return df
    
    @staticmethod
    def create_rolling_features(df: pd.DataFrame, value_col: str = 'value', windows: List[int] = [5, 10, 30]) -> pd.DataFrame:
        """Create rolling window features."""
        df = df.copy()
        df = df.sort_values('ts')
        
        for window in windows:
            rolling = df.groupby(['site_id', 'asset_id', 'metric'])[value_col].rolling(window=window, min_periods=1)
            df[f'{value_col}_rolling_mean_{window}'] = rolling.mean().reset_index(0, drop=True)
            df[f'{value_col}_rolling_std_{window}'] = rolling.std().reset_index(0, drop=True)
            df[f'{value_col}_rolling_min_{window}'] = rolling.min().reset_index(0, drop=True)
            df[f'{value_col}_rolling_max_{window}'] = rolling.max().reset_index(0, drop=True)
        
        return df
    
    @staticmethod
    def create_statistical_features(df: pd.DataFrame, value_col: str = 'value') -> pd.DataFrame:
        """Create statistical features."""
        df = df.copy()
        
        # Z-score within each group
        df['zscore'] = df.groupby(['site_id', 'asset_id', 'metric'])[value_col].transform(
            lambda x: (x - x.mean()) / x.std() if x.std() > 0 else 0
        )
        
        # Percentile rank
        df['percentile_rank'] = df.groupby(['site_id', 'asset_id', 'metric'])[value_col].rank(pct=True)
        
        # Distance from median
        df['distance_from_median'] = df.groupby(['site_id', 'asset_id', 'metric'])[value_col].transform(
            lambda x: np.abs(x - x.median())
        )
        
        return df

class MultiModelAnomalyDetector:
    """Enhanced anomaly detector with multiple algorithms."""
    
    def __init__(self, config: ModelConfig):
        self.config = config
        self.models = {}
        self.scalers = {}
        self.feature_engineer = FeatureEngineer()
        
        # Initialize Azure ML client if enabled
        if config.enable_azure_ml and all([
            config.azure_subscription_id,
            config.azure_resource_group, 
            config.azure_workspace_name
        ]):
            try:
                credential = DefaultAzureCredential()
                self.ml_client = MLClient(
                    credential=credential,
                    subscription_id=config.azure_subscription_id,
                    resource_group_name=config.azure_resource_group,
                    workspace_name=config.azure_workspace_name
                )
                logger.info("Azure ML client initialized")
            except Exception as e:
                logger.error(f"Failed to initialize Azure ML client: {e}")
                self.ml_client = None
        else:
            self.ml_client = None
    
    def prepare_features(self, df: pd.DataFrame) -> pd.DataFrame:
        """Prepare features for training."""
        logger.info("Engineering features...")
        
        # Create time-based features
        df = self.feature_engineer.create_time_features(df)
        
        # Create lag features
        df = self.feature_engineer.create_lag_features(df)
        
        # Create rolling features
        df = self.feature_engineer.create_rolling_features(df)
        
        # Create statistical features
        df = self.feature_engineer.create_statistical_features(df)
        
        # Drop rows with NaN values created by lag/rolling features
        df = df.dropna()
        
        logger.info(f"Feature engineering complete. Shape: {df.shape}")
        return df
    
    def train_isolation_forest(self, X: np.ndarray, metric: str) -> Dict[str, Any]:
        """Train Isolation Forest model."""
        logger.info(f"Training Isolation Forest for {metric}")
        
        # Grid search for best parameters
        param_grid = {
            'contamination': [0.01, 0.02, 0.05],
            'n_estimators': [50, 100, 200],
            'max_features': [0.5, 0.75, 1.0]
        }
        
        iso_forest = IsolationForest(random_state=self.config.random_state)
        
        # Custom scorer for unsupervised learning
        def anomaly_score(estimator, X):
            scores = estimator.decision_function(X)
            return np.mean(scores)
        
        grid_search = GridSearchCV(
            iso_forest, param_grid, 
            scoring=anomaly_score,
            cv=3, n_jobs=-1
        )
        
        grid_search.fit(X)
        best_model = grid_search.best_estimator_
        
        logger.info(f"Best parameters for {metric}: {grid_search.best_params_}")
        
        return {
            'model': best_model,
            'best_params': grid_search.best_params_,
            'best_score': grid_search.best_score_
        }
    
    def train_dbscan_detector(self, X: np.ndarray, metric: str) -> Dict[str, Any]:
        """Train DBSCAN-based anomaly detector."""
        logger.info(f"Training DBSCAN detector for {metric}")
        
        # Grid search for DBSCAN parameters
        eps_values = np.arange(0.1, 2.0, 0.1)
        min_samples_values = [3, 5, 10, 15]
        
        best_score = -1
        best_params = {}
        best_model = None
        
        for eps in eps_values:
            for min_samples in min_samples_values:
                dbscan = DBSCAN(eps=eps, min_samples=min_samples)
                labels = dbscan.fit_predict(X)
                
                # Calculate silhouette score if we have clusters
                n_clusters = len(set(labels)) - (1 if -1 in labels else 0)
                if n_clusters > 1:
                    from sklearn.metrics import silhouette_score
                    score = silhouette_score(X, labels)
                    if score > best_score:
                        best_score = score
                        best_params = {'eps': eps, 'min_samples': min_samples}
                        best_model = dbscan
        
        return {
            'model': best_model,
            'best_params': best_params,
            'best_score': best_score
        }
    
    def train_ensemble_detector(self, X: np.ndarray, y: np.ndarray, metric: str) -> Dict[str, Any]:
        """Train ensemble model for supervised anomaly detection."""
        logger.info(f"Training ensemble detector for {metric}")
        
        # Split data
        X_train, X_test, y_train, y_test = train_test_split(
            X, y, test_size=self.config.test_size, 
            random_state=self.config.random_state,
            stratify=y
        )
        
        # Grid search for Random Forest
        param_grid = {
            'n_estimators': [50, 100, 200],
            'max_depth': [5, 10, 15, None],
            'min_samples_split': [2, 5, 10],
            'min_samples_leaf': [1, 2, 4]
        }
        
        rf = RandomForestClassifier(random_state=self.config.random_state)
        grid_search = GridSearchCV(
            rf, param_grid, 
            cv=self.config.cv_folds,
            scoring='f1',
            n_jobs=-1
        )
        
        grid_search.fit(X_train, y_train)
        best_model = grid_search.best_estimator_
        
        # Evaluate on test set
        y_pred = best_model.predict(X_test)
        report = classification_report(y_test, y_pred, output_dict=True)
        
        logger.info(f"Best parameters for {metric}: {grid_search.best_params_}")
        logger.info(f"Test F1 score: {report['weighted avg']['f1-score']:.3f}")
        
        return {
            'model': best_model,
            'best_params': grid_search.best_params_,
            'test_score': report['weighted avg']['f1-score'],
            'classification_report': report
        }
    
    def train_models(self, df: pd.DataFrame) -> Dict[str, Dict[str, Any]]:
        """Train models for each metric."""
        logger.info("Starting model training...")
        
        # Prepare features
        df_features = self.prepare_features(df)
        
        # Define feature columns
        feature_cols = [col for col in df_features.columns if col not in [
            'ts', 'site_id', 'asset_id', 'metric', 'value', 'unit', 'quality'
        ]]
        
        results = {}
        
        for metric in df_features['metric'].unique():
            logger.info(f"Training models for metric: {metric}")
            
            # Filter data for this metric
            metric_data = df_features[df_features['metric'] == metric].copy()
            
            if len(metric_data) < 100:
                logger.warning(f"Insufficient data for {metric}: {len(metric_data)} samples")
                continue
            
            # Prepare features
            X = metric_data[feature_cols].values
            
            # Scale features
            scaler = RobustScaler()
            X_scaled = scaler.fit_transform(X)
            self.scalers[metric] = scaler
            
            # Create labels for supervised learning (if quality column exists)
            if 'quality' in metric_data.columns:
                y = (metric_data['quality'] != 'good').astype(int)
                has_labels = True
            else:
                y = None
                has_labels = False
            
            metric_results = {}
            
            # Train Isolation Forest (unsupervised)
            iso_result = self.train_isolation_forest(X_scaled, metric)
            metric_results['isolation_forest'] = iso_result
            
            # Train DBSCAN (unsupervised)
            dbscan_result = self.train_dbscan_detector(X_scaled, metric)
            metric_results['dbscan'] = dbscan_result
            
            # Train ensemble model (supervised, if labels available)
            if has_labels and y.sum() > 10:  # Need at least 10 anomalies
                ensemble_result = self.train_ensemble_detector(X_scaled, y, metric)
                metric_results['ensemble'] = ensemble_result
            
            results[metric] = metric_results
            
            # Log to MLflow if available
            if self.ml_client:
                self._log_to_mlflow(metric, metric_results, X_scaled.shape)
        
        self.models = results
        logger.info("Model training completed")
        return results
    
    def _log_to_mlflow(self, metric: str, results: Dict[str, Any], data_shape: Tuple[int, int]):
        """Log model results to MLflow."""
        try:
            with mlflow.start_run(run_name=f"anomaly_detection_{metric}"):
                mlflow.log_param("metric", metric)
                mlflow.log_param("data_shape", data_shape)
                mlflow.log_param("contamination_rate", self.config.contamination_rate)
                
                for model_name, model_result in results.items():
                    if 'best_params' in model_result:
                        for param, value in model_result['best_params'].items():
                            mlflow.log_param(f"{model_name}_{param}", value)
                    
                    if 'best_score' in model_result:
                        mlflow.log_metric(f"{model_name}_score", model_result['best_score'])
                    
                    if 'test_score' in model_result:
                        mlflow.log_metric(f"{model_name}_test_score", model_result['test_score'])
                    
                    # Log model
                    if 'model' in model_result:
                        mlflow.sklearn.log_model(
                            model_result['model'],
                            f"{model_name}_model"
                        )
        except Exception as e:
            logger.error(f"Failed to log to MLflow: {e}")
    
    def save_models(self, output_dir: Path):
        """Save trained models and scalers."""
        output_dir.mkdir(exist_ok=True, parents=True)
        
        # Save models
        models_path = output_dir / "models.joblib"
        joblib.dump(self.models, models_path)
        
        # Save scalers
        scalers_path = output_dir / "scalers.joblib"
        joblib.dump(self.scalers, scalers_path)
        
        logger.info(f"Models saved to {output_dir}")
    
    def load_models(self, models_dir: Path):
        """Load trained models and scalers."""
        models_path = models_dir / "models.joblib"
        scalers_path = models_dir / "scalers.joblib"
        
        if models_path.exists():
            self.models = joblib.load(models_path)
            logger.info("Models loaded successfully")
        
        if scalers_path.exists():
            self.scalers = joblib.load(scalers_path)
            logger.info("Scalers loaded successfully")
    
    def predict_anomalies(self, df: pd.DataFrame) -> pd.DataFrame:
        """Predict anomalies using trained models."""
        if not self.models:
            raise ValueError("No models trained. Call train_models() first.")
        
        # Prepare features
        df_features = self.prepare_features(df)
        
        # Define feature columns
        feature_cols = [col for col in df_features.columns if col not in [
            'ts', 'site_id', 'asset_id', 'metric', 'value', 'unit', 'quality'
        ]]
        
        results = []
        
        for metric in df_features['metric'].unique():
            if metric not in self.models:
                logger.warning(f"No trained model for metric: {metric}")
                continue
            
            # Filter data for this metric
            metric_data = df_features[df_features['metric'] == metric].copy()
            
            # Prepare features
            X = metric_data[feature_cols].values
            X_scaled = self.scalers[metric].transform(X)
            
            # Get predictions from each model
            metric_models = self.models[metric]
            predictions = {}
            
            if 'isolation_forest' in metric_models:
                iso_pred = metric_models['isolation_forest']['model'].predict(X_scaled)
                predictions['isolation_forest'] = (iso_pred == -1).astype(int)
            
            if 'ensemble' in metric_models:
                ensemble_pred = metric_models['ensemble']['model'].predict(X_scaled)
                predictions['ensemble'] = ensemble_pred
            
            # Combine predictions (majority vote)
            if predictions:
                pred_df = pd.DataFrame(predictions)
                metric_data['anomaly_prediction'] = pred_df.mean(axis=1) > 0.5
                metric_data['anomaly_confidence'] = pred_df.mean(axis=1)
            else:
                metric_data['anomaly_prediction'] = False
                metric_data['anomaly_confidence'] = 0.0
            
            results.append(metric_data)
        
        return pd.concat(results, ignore_index=True) if results else df_features

def main():
    """Main training pipeline."""
    config = ModelConfig()
    
    # Load data
    data_path = Path(__file__).parent.parent / "data" / "sample_historical.csv"
    if not data_path.exists():
        logger.error(f"Data file not found: {data_path}")
        return
    
    df = pd.read_csv(data_path, parse_dates=["ts"])
    logger.info(f"Loaded data: {df.shape}")
    
    # Initialize detector
    detector = MultiModelAnomalyDetector(config)
    
    # Train models
    results = detector.train_models(df)
    
    # Save models
    output_dir = Path(__file__).parent / "models"
    detector.save_models(output_dir)
    
    # Print summary
    logger.info("Training Summary:")
    for metric, metric_results in results.items():
        logger.info(f"  {metric}:")
        for model_name, model_result in metric_results.items():
            if 'best_score' in model_result:
                logger.info(f"    {model_name}: {model_result['best_score']:.3f}")

if __name__ == "__main__":
    main()
