import pandas as pd
from sqlalchemy import text
from database import target_engine

# CREATE GOLD SCHEMA

with target_engine.begin() as conn:
    conn.execute(text("CREATE SCHEMA IF NOT EXISTS gold"))

print("=" * 60)
print("CREATING GOLD LAYER")
print("=" * 60)

# READ SILVER TABLES

fact_tasks = pd.read_sql('SELECT * FROM silver."fact_tasks"', target_engine)
dim_employee = pd.read_sql('SELECT * FROM silver."dim_employee"', target_engine)
dim_project = pd.read_sql('SELECT * FROM silver."dim_project"', target_engine)
dim_priority = pd.read_sql('SELECT * FROM silver."dim_priority"', target_engine)
dim_milestone = pd.read_sql('SELECT * FROM silver."dim_milestone"', target_engine)

print("Silver tables loaded successfully.")

# 1. CREATE GRANULAR GOLD TASK TABLE (gold_task)

gold_task = fact_tasks.copy()

# Employee Details
gold_task = gold_task.merge(
    dim_employee[["EmployeeKey", "EmployeeName", "employee_id", "email"]],
    on="EmployeeKey",
    how="left"
)

# Project Details
gold_task = gold_task.merge(
    dim_project[["ProjectKey", "ProjectName", "ProjectOwner", "ProjectType"]],
    on="ProjectKey",
    how="left"
)

# Priority Details
gold_task = gold_task.merge(
    dim_priority[["PriorityKey", "Priority"]],
    on="PriorityKey",
    how="left"
)

# Milestone Details
gold_task = gold_task.merge(
    dim_milestone[["MilestoneKey", "Milestone"]],
    on="MilestoneKey",
    how="left"
)

# Ensure createdAt column exists
if "createdAt" not in gold_task.columns and "TaskCreatedAt" in gold_task.columns:
    gold_task["createdAt"] = gold_task["TaskCreatedAt"]

print("Dimension tables joined successfully.")

# Select final columns for gold_task
gold_task = gold_task[
    [
        "TaskID",
        "TaskName",
        "ProjectKey",
        "ProjectName",
        "ProjectOwner",
        "ProjectType",
        "EmployeeKey",
        "EmployeeName",
        "employee_id",
        "PriorityKey",
        "Priority",
        "MilestoneKey",
        "Milestone",
        "createdAt",
        "EstimationUpdatedDate",
        "CompletionDate",
        "DueDate",
        "EstimatedHours",
        "ActualHours",
        "ResolutionDays",
        "CompletedFlag",
        "OverdueFlag",
        "OnTimeFlag",
        "CompletedWithDueDateFlag"
    ]
]

gold_task = gold_task.sort_values(
    by=["ProjectType", "ProjectName", "EmployeeName", "TaskName"]
).reset_index(drop=True)

print("1. [OK] gold_task created.")

# 2. CREATE PRE-AGGREGATED GOLD KPI SUMMARY TABLE (gold_kpi_summary)

gold_kpi_summary = (
    gold_task
    .groupby(
        ["ProjectType", "ProjectName", "ProjectOwner", "EmployeeName", "Priority"],
        as_index=False
    )
    .agg(
        TotalTasksAssigned=("TaskID", "count"),
        TasksCompleted=("CompletedFlag", "sum"),
        TotalEstimatedHours=("EstimatedHours", "sum"),
        TotalActualHours=("ActualHours", "sum"),
        AvgResolutionDays=("ResolutionDays", "mean"),
        OverdueTasks=("OverdueFlag", "sum"),
        OnTimeCompletedTasks=("OnTimeFlag", "sum"),
        CompletedWithDueDateTasks=("CompletedWithDueDateFlag", "sum")
    )
)

# KPI-002: Completion Rate (%) = (Tasks Completed / Tasks Assigned) * 100
gold_kpi_summary["CompletionRatePct"] = (
    (gold_kpi_summary["TasksCompleted"] / gold_kpi_summary["TotalTasksAssigned"]) * 100
).round(2)

# KPI-007: On-Time Completion Rate (%) = (OnTimeCompletedTasks / CompletedWithDueDateTasks) * 100
gold_kpi_summary["OnTimeCompletionRatePct"] = (
    (gold_kpi_summary["OnTimeCompletedTasks"] / gold_kpi_summary["CompletedWithDueDateTasks"].replace(0, pd.NA)) * 100
).fillna(0).round(2)

gold_kpi_summary["AvgResolutionDays"] = gold_kpi_summary["AvgResolutionDays"].round(2)
gold_kpi_summary["TotalEstimatedHours"] = gold_kpi_summary["TotalEstimatedHours"].round(2)
gold_kpi_summary["TotalActualHours"] = gold_kpi_summary["TotalActualHours"].round(2)

# Column reordering
gold_kpi_summary = gold_kpi_summary[
    [
        "ProjectType",
        "ProjectName",
        "ProjectOwner",
        "EmployeeName",
        "Priority",
        "TotalTasksAssigned",
        "TasksCompleted",
        "CompletionRatePct",
        "TotalEstimatedHours",
        "TotalActualHours",
        "AvgResolutionDays",
        "OverdueTasks",
        "OnTimeCompletedTasks",
        "OnTimeCompletionRatePct"
    ]
].sort_values(by=["ProjectType", "ProjectName", "EmployeeName", "Priority"]).reset_index(drop=True)

print("2. [OK] gold_kpi_summary created.")

# WRITE GOLD TABLES TO DATABASE

gold_task.to_sql(
    "gold_task",
    target_engine,
    schema="gold",
    if_exists="replace",
    index=False
)

gold_kpi_summary.to_sql(
    "gold_kpi_summary",
    target_engine,
    schema="gold",
    if_exists="replace",
    index=False
)

# VALIDATION & PIPELINE COMPLETION

print("=" * 60)
print("GOLD LAYER CREATED SUCCESSFULLY")
print("=" * 60)

print("\nTables Loaded:\n")
print("[OK] gold_task")
print("[OK] gold_kpi_summary")

print("\nQuick Validation:\n")
print("Total Records in gold_task       :", len(gold_task))
print("Total Records in gold_kpi_summary:", len(gold_kpi_summary))
print("Total Projects                  :", gold_task["ProjectName"].nunique())
print("Total Employees                 :", gold_task["EmployeeName"].nunique())
print("Completed Tasks (KPI-001)       :", gold_task["CompletedFlag"].sum())
print("Overdue Tasks   (KPI-006)       :", gold_task["OverdueFlag"].sum())
print("On Time Tasks   (KPI-007)       :", gold_task["OnTimeFlag"].sum())

print("=" * 60)
print("Gold Layer Execution Completed Successfully.")
print("=" * 60)