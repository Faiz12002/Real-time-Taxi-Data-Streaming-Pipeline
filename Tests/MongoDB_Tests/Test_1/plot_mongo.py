import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots

# 1. Load data
df = pd.read_csv("Tests/mongo_metrics.csv")

# 2. Create a relative time axis (start at 0)
df['time_sec'] = df['timestamp'] - df['timestamp'].iloc[0]

# 3. Create Subplots (2 rows, 1 column)
fig = make_subplots(
    rows=2, cols=1,
    subplot_titles=("MongoDB Ingestion Speed (Mass Ingestion)", "MongoDB Insert Latency"),
    shared_xaxes=True,  # Align the x-axis for both plots
    vertical_spacing=0.15
)

# 4. Plot 1: Throughput (Blue)
fig.add_trace(
    go.Scatter(
        x=df['time_sec'],
        y=df['e2e_throughput'],
        mode='lines',
        name='Throughput',
        line=dict(color='blue')
    ),
    row=1, col=1
)

# 5. Plot 2: Latency (Red)
fig.add_trace(
    go.Scatter(
        x=df['time_sec'],
        y=df['db_write_latency'],
        mode='lines',
        name='Batch Latency',
        line=dict(color='red')
    ),
    row=2, col=1
)

# 6. Update Layout and Axis Labels
fig.update_layout(
    height=800,  # Adjust height as needed
    width=1000,
    title_text="MongoDB Ingestion Performance Metrics",
    showlegend=True
)

# Y-axis labels
fig.update_yaxes(title_text="Docs / Sec", row=1, col=1)
fig.update_yaxes(title_text="Latency (sec per batch)", row=2, col=1)

# X-axis label (only needs to be on the bottom plot)
fig.update_xaxes(title_text="Time (seconds)", row=2, col=1)

# 7. Show and Save
fig.show()

# To save as an interactive HTML file (Recommended for Plotly)
fig.write_html("mongo_ingestion_results.html")

# To save as a static PNG (Requires 'pip install -U kaleido')
fig.write_image("mongo_ingestion_results.png")