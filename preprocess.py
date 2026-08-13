import pandas as pd

INPUT_FILE = "data/household_power_consumption.txt"
OUTPUT_FILE = "data/energy_clean.csv"

print("Loading dataset...")

df = pd.read_csv(
    INPUT_FILE,
    sep=";",
    na_values=["?"]
)

print("Original shape:", df.shape)

# Combine Date and Time into one timestamp
df["Timestamp"] = pd.to_datetime(
    df["Date"] + " " + df["Time"],
    dayfirst=True,
    errors="coerce"
)

# Columns containing numerical measurements
numeric_columns = [
    "Global_active_power",
    "Global_reactive_power",
    "Voltage",
    "Global_intensity",
    "Sub_metering_1",
    "Sub_metering_2",
    "Sub_metering_3"
]

# Convert columns to numeric
for column in numeric_columns:
    df[column] = pd.to_numeric(
        df[column],
        errors="coerce"
    )

print("Missing values before interpolation:")
print(df[numeric_columns].isna().sum())

# Fill missing numerical values
df[numeric_columns] = df[numeric_columns].interpolate()

# Remove rows with invalid timestamps
df = df.dropna(subset=["Timestamp"])

# Keep only the columns needed for our project
df = df[
    [
        "Timestamp",
        "Global_active_power",
        "Global_reactive_power",
        "Voltage",
        "Global_intensity",
        "Sub_metering_1",
        "Sub_metering_2",
        "Sub_metering_3"
    ]
]

# Save cleaned dataset
df.to_csv(
    OUTPUT_FILE,
    index=False
)

print()
print("Cleaned shape:", df.shape)
print("Saved to:", OUTPUT_FILE)

print()
print("First 5 rows:")
print(df.head())