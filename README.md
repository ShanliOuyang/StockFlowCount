# StockFlowCount

A **MapReduce-based stock capital flow analysis system** that processes high-frequency trade data from the Chinese A-share market to compute capital flow indicators across customizable time windows.

## Table of Contents

- [Overview](#overview)
- [Features](#features)
- [Data](#data)
- [Architecture](#architecture)
- [Algorithms](#algorithms)
  - [Time Window Grouping](#time-window-grouping)
  - [Buy/Sell Classification](#buysell-classification)
  - [Trade Tier Classification](#trade-tier-classification)
  - [Capital Flow Computation](#capital-flow-computation)
- [Code Structure](#code-structure)
- [Two-Stage MapReduce Pipeline](#two-stage-mapreduce-pipeline)
  - [Stage 1: Trade Classification](#stage-1-trade-classification)
  - [Stage 2: Group Aggregation](#stage-2-group-aggregation)
- [Prerequisites](#prerequisites)
- [Build](#build)
- [Usage](#usage)
- [Output Format](#output-format)
- [Tech Stack](#tech-stack)

---

## Overview

This project analyzes intraday stock transaction data to identify **capital flow patterns** — distinguishing between institutional ("主力") and retail trading activity. It processes raw exchange-level trade data through a **two-stage MapReduce pipeline** on Apache Hadoop, classifying each trade into one of four size tiers (extra-large, large, medium, small) and aggregating buy/sell volume and value across configurable time intervals.

The analysis is performed per individual stock (identified by its security ID) and produces time-windowed summaries of:

- Net institutional capital inflow/outflow
- Buy and sell volume and value, broken down by trade size tier

## Features

- **Two-stage MapReduce pipeline**: chained Hadoop jobs for modular data processing
- **Configurable time windows**: control the granularity of intraday analysis (e.g., 5-minute, 15-minute, 30-minute windows)
- **Trade size tier classification**: categorizes trades as extra-large, large, medium, or small based on absolute and relative thresholds
- **Buy/sell direction inference**: determines the active (aggressive) side of each trade via order index comparison
- **Sorted group output**: results are ordered by time window index using a `TreeMap` for downstream readability
- **Hadoop 3.x compatible**: built on Hadoop 3.1.3 client libraries

## Data

The system expects raw trade data in the following format (tab-separated, consumed from HDFS):

```
/data/am_hq_trade_spot.txt   — Morning session trade records
/data/pm_hq_trade_spot.txt   — Afternoon session trade records
```

Each record contains fields including:
- Security ID (stock code)
- Trade time (format: `yyyyMMddHHmmssSSS`)
- Bid/Offer order index numbers
- Trade price and quantity
- Trade validity flag

A small sample dataset is also provided in the `data/` directory for reference:

| File | Description |
|------|-------------|
| `data/stock_info.txt` | Stock reference lookup (code, name, exchange) |
| `data/stock_transaction.csv` | Sample daily transaction summaries (code, date, open, close, volume) |

## Architecture

```
┌──────────────────────────────────────────────────────────────┐
│                   MapReduce Job 1 (Trade Classification)      │
│                                                              │
│  HDFS Input ──► PriceMapper ──► Shuffle/Sort ──► PriceReducer │
│  (Trade Data)  (filter & tag)                  (tier classify)│
│                                                per (group,    │
│                                                  order) pair  │
└──────────────────────┬───────────────────────────────────────┘
                       │ Intermediate output
                       ▼
┌──────────────────────────────────────────────────────────────┐
│                   MapReduce Job 2 (Group Aggregation)         │
│                                                              │
│  HDFS Input ──► PriceGroupMapper ──► Shuffle/Sort ──►         │
│  (Job1 output)  (pass-through)                    PriceGroup │
│                                                     Reducer  │
│                                                  (sum + sort) │
└──────────────────────┬───────────────────────────────────────┘
                       │
                       ▼
                 Final Output (CSV rows sorted by time window)
```

## Algorithms

### Time Window Grouping

The trading day is divided into equal-length **time windows** according to a configurable `TWindow` parameter (in seconds).

- **Morning session**: 09:30 – 11:30 (7,200 seconds)
- **Afternoon session**: 13:00 – 15:00 (7,200 seconds)

Given a window size `W` (e.g., 900 seconds = 15 minutes):

```
morningGroups = (11:30 - 09:30) / W
afternoonGroups = (15:00 - 13:00) / W

groupNumber = (time - morningStart) / W + 1                                 (morning)
groupNumber = (time - afternoonStart) / W + morningGroups + 1               (afternoon)
```

Edge times (exactly at 11:30 or 15:00) are assigned to the last group of their respective session.

**Implementation**: [`TimeGrouping.java`](src/main/java/mapper/TimeGrouping.java)

### Buy/Sell Classification

For each executed trade, the **active (aggressive) side** is determined by comparing the bid and offer order index numbers:

- If `BidOrderIndex ≤ OfferOrderIndex` → **active sell** (the sell order was placed earlier, the incoming buy matched against it)
- If `BidOrderIndex > OfferOrderIndex` → **active buy** (the buy order was placed earlier)

This is a standard approach used in market microstructure analysis to infer trade direction from order book data.

**Implementation**: [`PriceMapper.java`](src/main/java/mapper/PriceMapper.java)

### Trade Tier Classification

Each trade (aggregated by time window and direction) is classified into one of four tiers based on quantity, value, and proportion of the total market base:

| Tier | Threshold |
|------|-----------|
| **Extra-Large (超大单)** | qty ≥ 200,000 **or** value ≥ 1,000,000 **or** qty/base ≥ 0.3% |
| **Large (大单)** | qty ≥ 60,000 **or** value ≥ 300,000 **or** 0.1% ≤ qty/base < 0.3% |
| **Medium (中单)** | qty ≥ 10,000 **or** value ≥ 50,000 **or** 0.017% ≤ qty/base < 0.1% |
| **Small (小单)** | All remaining trades |

The base quantity (`qtyBase = 17,170,245,800`) serves as a normalization factor for relative size comparison.

**Implementation**: [`PriceReducer.java`](src/main/java/reducer/PriceReducer.java)

### Capital Flow Computation

For each time window, the following indicators are computed:

```
主力净流入 (Net Institutional Inflow) = 主力流入 - 主力流出
   = (LargeBidValue + BigBidValue) - (LargeOfferValue + BigOfferValue)

主力流入 (Institutional Inflow)  = LargeBidValue + BigBidValue
主力流出 (Institutional Outflow) = LargeOfferValue + BigOfferValue
```

The "主力" (main force/institutional) activity is represented by extra-large and large trades combined, under the assumption that retail investors rarely execute trades of such size.

## Code Structure

```
StockFlowCount/
├── pom.xml                              # Maven project configuration
├── data/
│   ├── stock_info.txt                   # Stock reference data
│   └── stock_transaction.csv            # Sample transaction summaries
├── out/                                 # Pre-built JAR artifacts
└── src/
    └── main/
        ├── java/
        │   ├── driver/
        │   │   └── PriceDriver.java     # Entry point: orchestrates both MapReduce jobs
        │   ├── mapper/
        │   │   ├── PriceMapper.java     # Job 1 Mapper: filters trades, determines direction & time group
        │   │   ├── PriceGroupMapper.java# Job 2 Mapper: passes through intermediate data
        │   │   └── TimeGrouping.java    # Utility: time window grouping logic
        │   └── reducer/
        │       ├── PriceReducer.java    # Job 1 Reducer: trade size tier classification
        │       └── PriceGroupReducer.java # Job 2 Reducer: aggregates by group, sorts output
        └── resources/
            ├── log4j.properties         # Logging configuration
            └── META-INF/
                └── MANIFEST.MF          # JAR manifest
```

### Component Responsibilities

| Component | Role |
|-----------|------|
| `PriceDriver` | Main class — parses CLI arguments (`securityID`, `TWindow`), configures and chains two MapReduce jobs |
| `PriceMapper` | Filters raw trades by security ID and validity, maps each trade to a `(group, direction)` key, emits `(price, quantity)` pairs |
| `PriceReducer` | Aggregates all trades sharing the same `(group, direction)` key, classifies the aggregated trade into a size tier, emits 19 computed fields |
| `PriceGroupMapper` | Reads Job 1 output, extracts the group number from the key, emits `(group, data)` pairs |
| `PriceGroupReducer` | Sums all trade results within each time group, stores in a `TreeMap` for sorted output by group index, writes CSV-format results |
| `TimeGrouping` | Static utility that maps a trade timestamp to a `(groupNumber, timeRange)` pair based on the configured window size |

## Two-Stage MapReduce Pipeline

### Stage 1: Trade Classification

**Input**: Raw trade records from HDFS (`/data/am_hq_trade_spot.txt`, `/data/pm_hq_trade_spot.txt`)

**Mapper** (`PriceMapper`):
1. Reads two runtime parameters: `securityID` (target stock) and `TWindow` (time window in seconds)
2. Parses each trade record (tab-separated)
3. Filters: matches the target `securityID`, trade validity flag = `"F"`, and trade time falls within market hours
4. Determines the active side (buy/sell) by comparing bid and offer order indices
5. Computes the time group using `TimeGrouping.findTimeGroup()`
6. Emits: `((groupNumber, timeRange, orderIndex, direction), (price, quantity))`

**Reducer** (`PriceReducer`):
1. Aggregates all `(price, quantity)` pairs for each unique key
2. Computes total quantity and total value for the aggregate
3. Classifies into one of four size tiers (extra-large/large/medium/small)
4. Computes capital flow components
5. Emits: `((group, timeRange), 19-tab-separated-field-string)`

**Intermediate Output**: `/outputNotGroup.txt`

### Stage 2: Group Aggregation

**Input**: Stage 1 intermediate output

**Mapper** (`PriceGroupMapper`):
1. Splits the key to extract the group number
2. Emits: `(group, 19-field-data-string)`

**Reducer** (`PriceGroupReducer`):
1. Accumulates all 19 fields across trades in the same time group
2. Stores results in a `TreeMap<Integer, String>` keyed by group number (ensuring sorted output)
3. In the `cleanup()` phase, iterates the `TreeMap` in ascending order and writes each row as: `19 comma-separated fields, timeRange`

**Final Output**: `/outputFinal.txt`

## Prerequisites

- **Java 8** or higher
- **Apache Hadoop 3.x** (tested with 3.1.3)
- **Apache Maven 3.x**
- HDFS with trade data at the expected input paths

## Build

```bash
# Clone the repository
git clone https://github.com/ShanliOuyang/StockFlowCount.git
cd StockFlowCount

# Build with Maven
mvn clean package
```

The compiled JAR will be available in the `target/` directory.

## Usage

Run the JAR on a Hadoop cluster:

```bash
hadoop jar StockFlowCount.jar driver.PriceDriver <securityID> <TWindow>
```

**Parameters**:

| Parameter | Description | Example |
|-----------|-------------|---------|
| `securityID` | Target stock code | `002211` (宏达新材) |
| `TWindow` | Time window size in seconds (must divide evenly into 7200) | `900` (15 minutes) |

**Example**:

```bash
# Analyze stock 601319 (中国人保) with 30-minute time windows
hadoop jar StockFlowCount.jar driver.PriceDriver 601319 1800
```

## Output Format

The final output is a tab-separated file at `/outputFinal.txt` on HDFS. The first row is a header, followed by one data row per time window:

| # | Field | Description |
|---|-------|-------------|
| 1 | 主力净流入 | Net institutional inflow (`inflow - outflow`) |
| 2 | 主力流入 | Total institutional buy value |
| 3 | 主力流出 | Total institutional sell value |
| 4 | 超大买单成交量 | Extra-large buy volume |
| 5 | 超大买单成交额 | Extra-large buy value |
| 6 | 超大卖单成交量 | Extra-large sell volume |
| 7 | 超大卖单成交额 | Extra-large sell value |
| 8 | 大买单成交量 | Large buy volume |
| 9 | 大买单成交额 | Large buy value |
| 10 | 大卖单成交量 | Large sell volume |
| 11 | 大卖单成交额 | Large sell value |
| 12 | 中买单成交量 | Medium buy volume |
| 13 | 中买单成交额 | Medium buy value |
| 14 | 中卖单成交量 | Medium sell volume |
| 15 | 中卖单成交额 | Medium sell value |
| 16 | 小买单成交量 | Small buy volume |
| 17 | 小买单成交额 | Small buy value |
| 18 | 小卖单成交量 | Small sell volume |
| 19 | 小卖单成交额 | Small sell value |
| 20 | 时间区间 | Time window range (format: `yyyyMMddHHmmssSSS to yyyyMMddHHmmssSSS`) |

## Tech Stack

- **Language**: Java 8
- **Framework**: Apache Hadoop 3.1.3 (MapReduce)
- **Build Tool**: Maven
- **Logging**: SLF4J 1.7.32 + Logback 1.2.6
- **Data Format**: Tab-separated values (TSV), CSV
