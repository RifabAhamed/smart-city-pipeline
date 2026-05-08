import pandas as pd
import os

def generate_report():
    # Read Parquet files written by Spark
    data_path = 'data/traffic_sink'
    if not os.path.exists(data_path):
        print("No data available yet.")
        return
        
    print("Reading Spark aggregated data...")
    df = pd.read_parquet(data_path, engine='pyarrow')
    
    if df.empty:
        print("Dataframe is empty. Did Spark run long enough?")
        return

    # Identify Peak Traffic (Lowest Congestion Index / Speed) per junction
    peak_traffic = df.loc[df.groupby('sensor_id')['congestion_index'].idxmin()]
    
    # Generate CSV Report
    report_path = 'data/Police_Intervention_Report.csv'
    peak_traffic.to_csv(report_path, index=False)
    print(f"SUCCESS: Final report generated at {report_path}")

if __name__ == "__main__":
    generate_report()