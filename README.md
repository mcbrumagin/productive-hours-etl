# Cloud & Data Engineer Assessment - ShyftOff

## Overview
Using the provided CSV file design a pipeline that that converts the event data into a 30-minute
interval data shape. With the following structure.

Extension Interval Productive Hours
ShyftOff 10/1/2024 10:00:00 AM 0.33
ShyftOff 10/1/2024 10:30:00 AM 0.5

## Requirements

The natural key for the output structure is Extension + Interval Start. Each interval is constrained to be on the 0 or 30 for all hours of the day. Productive hours is the sum of time between events “Done On” when the “Action” is either: “REMVCEON” or “ONLINE”; or “OFFLINE” and “Detail” is “Backoffice”. All other events are not productive. Each row has a maximum productive hours value of 0.5.

1. Use SQL to create a query (view or function) that converts the input CSV shape into the output shape above.
2. Describe the design of an alerting feature, using SQL or Python, that could notify when there is no data for intervals within the past 24 hours


## Data & Requirements Analysis

CSV format: "Done On","Extension","Action","Details"

- csv is not ordered, could be multiple csv files appended together
  - requires structured sorting into transient tables based on our natural key
    - could theoretically be optimized if there were a fixed csv file size before appending
- after data is sorted into time-series per extension
  - track ext + interval start for 00:00 or 30:00 (minutes)
    - maintain our own 30 minute interval clock from initial data time to final
    - we will query our sorted temp table for matching times
      - `>= xx:00:00 && < xx:30:00 OR >= xx:30:00 && < xx+1:00:00`
      - for all matching "Done On" times in range
        - with (Action REMVCEON OR ONLINE) OR (Action OFFLINE and Detail "Backoffice")
        - track start time for productive interval
      - for all other matching "Done On" times in range (non-productive)
        - calculate total 30 minute interval blocks
          - insert starting block duration (next interval start time - productive start)
          - insert n x .5 productive blocks for full 30 minute elapsed intervals
          - insert final block duration (productive end - last interval start)

### Data cleanliness
- After filtering and ordering for individuals it seems there are duplicate entries with 2 significant microsecond digits instead of 3. theoretically this shouldn't affect calculations, but it may be worth cleansing duplicates before processing
  - for now we will ignore it since it shouldn't affect the final outcome as times/events are the same
  - this may impact overall performance

## Robust Notifier Design

Research Airflow notifier:
https://airflow.apache.org/docs/apache-airflow/stable/howto/notifications.html

