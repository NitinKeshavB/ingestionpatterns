# API Documentation

## Overview
This repository contains the data ingestion framework for processing various data sources including Verint, Cognigy, LiveAgent, and Salesforce. The framework handles the extraction, transformation, and loading of data through a configurable pipeline.

## Project Structure

api/ 
├── src/ 
│ ├── utils/ 
│ │ ├── IngestionHandler.py # Main ingestion orchestration 
│ │ ├── df_utils.py # Dataframe utility functions
│ │ ├── aif_utils.py # Dataframe utility functions
│ ├── aifv2/ # Generic version under Verint
│ │ ├── src_stg.py # Source to Stage processing 
│ │ ├── stg_lak.py # Stage to Lake processing 
│ ├── aif/ # AIF processing modules 
│ │ ├── aif_src_stage.py # Source to Stage for AIF 
│ │ ├── aif_stg_lake.py # Stage to Lake for AIF
│ │ ├── aif_src_stage_cognigy.py # Stage to Lake for AIF - Cognigy specific
│ │ ├── aif_src_stg_liveagent.py # Stage to Lake for AIF - LiveAgent specific

## Tech Debt
Currently, aifv2 folder is created as a temporary arrangement. Need to evaluate the code for other projects
before standardizing the framework

## Key Components

### IngestionHandler
The `IngestionHandler.py` provides the main orchestration logic for data ingestion from various sources. It dynamically loads the appropriate modules based on the source system and executes the ingestion pipeline.

### Credential Management
The system uses Hadoop credential stores (JCEKS) for secure password management. Access credentials are stored in Azure Blob Storage and accessed using proper authentication.

## Usage

### Basic Execution
```python
from src.utils.IngestionHandler import get_ingestion_handler

# Initialize contexts and parameters
result = get_ingestion_handler(sc, hc, aif_meta, properties, input_feed, args)