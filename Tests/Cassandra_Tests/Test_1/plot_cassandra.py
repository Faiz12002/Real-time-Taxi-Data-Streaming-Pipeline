import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots

# Load Data
df = pd.read_csv("Tests/cassandra_ingestion_metrics.csv")

# Create Relative Time
df['time_sec'] = df['timestamp'] - df['timestamp'].iloc[0]

# Setup Subplots
fig = make_subplots(
    rows=2, cols=1,
    subplot_titles=("End-to-End Throughput (Kafka → Cassandra)", "Cassandra Batch Write Latency"),
    shared_xaxes=True,
    vertical_spacing=0.15
)

# 1. Throughput Trace
fig.add_trace(
    go.Scatter(x=df['time_sec'], y=df['throughput'], mode='lines', name='Throughput', line=dict(color='#00CC96')),
    row=1, col=1
)

# 2. Latency Trace
fig.add_trace(
    go.Scatter(x=df['time_sec'], y=df['db_write_latency'], mode='lines', name='Write Latency', line=dict(color='#EF553B')),
    row=2, col=1
)

# Formatting
fig.update_layout(height=800, width=1000, title_text="Cassandra Mass Ingestion Performance", showlegend=False)
fig.update_yaxes(title_text="Events / Sec", row=1, col=1)
fig.update_yaxes(title_text="Seconds per Batch", row=2, col=1)
fig.update_xaxes(title_text="Time (seconds)", row=2, col=1)

fig.show()
# fig.write_image("cassandra_results.png") # Uncomment to save