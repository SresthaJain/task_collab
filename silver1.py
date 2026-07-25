import pandas as pd
from sqlalchemy import inspect, text
from database import target_engine

# CREATE SILVER SCHEMA

with target_engine.begin() as conn:
    conn.execute(text("CREATE SCHEMA IF NOT EXISTS silver"))

print("=" * 60)
print("CREATING SILVER LAYER")
print("=" * 60)

# SOURCE TABLES

tables = [
    "Charts",
    "Priorities",
    "TaskActivities",
    "Users",
    "Worklists",
    "Milestones",
    "LogHours",
    "Processes"
]

# HELPER FUNCTION

def hhmm_to_decimal(value):

    if pd.isna(value) or value == "":
        return None

    try:
        h, m = map(int, str(value).split(":"))
        return round(h + (m / 60), 2)
    except:
        return None

# DATE COLUMNS

date_columns = [
    "createdAt",
    "updatedAt",
    "updated_task_at",
    "start_date",
    "end_date",
    "date"
]

# NUMERIC COLUMNS

numeric_columns = [
    "estimation",
    "hours",
    "hours_calc"
]

# READ BRONZE TABLES

dfs = {}

for table in tables:

    print("=" * 60)
    print(f"Processing {table}")
    print("=" * 60)

    df = pd.read_sql(
        f'SELECT * FROM bronze."{table}"',
        target_engine
    )

    df.drop_duplicates(inplace=True)

    if table == "Charts":

        df.drop(
            columns=["description"],
            errors="ignore",
            inplace=True
        )

    elif table == "TaskActivities":

        df.drop(
            columns=["description"],
            errors="ignore",
            inplace=True
        )

    elif table == "Users":

        df.drop(
            columns=[
                "date_of_birth",
                "joining_date",
                "speciality",
                "password",
                "azure_id",
                "image_url"
            ],
            errors="ignore",
            inplace=True
        )

    elif table == "Worklists":

        df.drop(
            columns=["location"],
            errors="ignore",
            inplace=True
        )

    # ------------------------------------
    # Convert Dates
    # ------------------------------------

    for col in date_columns:

        if col in df.columns:

            df[col] = pd.to_datetime(
                df[col],
                errors="coerce"
            )

    # ------------------------------------
    # Convert HH:MM
    # ------------------------------------

    if table == "Charts" and "estimation" in df.columns:
        df["estimation"] = df["estimation"].apply(hhmm_to_decimal)

    if table == "TaskActivities" and "estimation" in df.columns:
        df["estimation"] = df["estimation"].apply(hhmm_to_decimal)

    if table == "LogHours" and "hours" in df.columns:
        df["hours"] = df["hours"].apply(hhmm_to_decimal)

    # ------------------------------------
    # Numeric
    # ------------------------------------

    for col in numeric_columns:

        if col in df.columns:

            df[col] = pd.to_numeric(
                df[col],
                errors="coerce"
            )

    # ------------------------------------
    # Trim Strings
    # ------------------------------------

    text_cols = df.select_dtypes(
        include=["object", "string"]
    ).columns

    for col in text_cols:

        df[col] = (
            df[col]
            .astype(str)
            .str.strip()
            .replace("nan", pd.NA)
        )

    # ------------------------------------
    # Employee Name
    # ------------------------------------

    if table == "Users":

        df["EmployeeName"] = (
            df["first_name"].fillna("")
            + " "
            + df["last_name"].fillna("")
        ).str.strip()

    dfs[table] = df

print("Bronze tables cleaned successfully.")


# STANDARDIZE COLUMN NAMES

processes = dfs["Processes"].rename(
    columns={
        "id": "ProjectTypeID",
        "proc_name": "ProjectType"
    }
)

priorities = dfs["Priorities"].rename(
    columns={
        "id": "PriorityID",
        "priority_name": "Priority"
    }
)

milestones = dfs["Milestones"].rename(
    columns={
        "id": "MilestoneID",
        "milestone_name": "Milestone"
    }
)

users = dfs["Users"].rename(
    columns={
        "id": "EmployeeID"
    }
)

worklists = dfs["Worklists"].rename(
    columns={
        "id": "ProjectID",
        "name": "ProjectName",
        "owner": "ProjectOwner"
    }
)

taskactivities = dfs["TaskActivities"].rename(
    columns={
        "id": "TaskActivityID",
        "name": "TaskName"
    }
)

charts = dfs["Charts"].rename(
    columns={
        "id": "ChartID",
        "name": "TaskName"
    }
)

loghours = dfs["LogHours"]

print("Bronze tables standardized successfully.")

# DATABASE INSPECTOR

inspector = inspect(target_engine)

# LOAD EXISTING DIMENSION

def load_existing_dimension(table_name):

    if inspector.has_table(
        table_name,
        schema="silver"
    ):

        return pd.read_sql(
            f'SELECT * FROM silver."{table_name}"',
            target_engine
        )

    return pd.DataFrame()

# GENERATE DIMENSION

def generate_dimension(
    source_df,
    existing_df,
    business_key,
    surrogate_key,
    columns
):

    source = (
        source_df[columns]
        .drop_duplicates()
        .copy()
    )

    if existing_df.empty:

        source.insert(
            0,
            surrogate_key,
            range(
                1,
                len(source) + 1
            )
        )

        return source

    existing = existing_df[
        [
            business_key,
            surrogate_key
        ]
    ]

    source = source.merge(
        existing,
        on=business_key,
        how="left"
    )

    next_key = (
        existing_df[surrogate_key].max()
        + 1
    )

    mask = source[surrogate_key].isna()

    source.loc[
        mask,
        surrogate_key
    ] = range(
        next_key,
        next_key + mask.sum()
    )

    source[surrogate_key] = (
        source[surrogate_key]
        .astype(int)
    )

    return source[
        [surrogate_key] + columns
    ]

print("Preparation completed successfully.")


# DIM_EMPLOYEE

existing_employee = load_existing_dimension(
    "dim_employee"
)

dim_employee = generate_dimension(
    source_df=users,
    existing_df=existing_employee,
    business_key="EmployeeID",
    surrogate_key="EmployeeKey",
    columns=[
        "EmployeeID",
        "EmployeeName",
        "employee_id",
        "email"
    ]
)

print("dim_employee created.")

# DIM_PROJECT_TYPE

existing_project_type = load_existing_dimension(
    "dim_project_type"
)

dim_project_type = generate_dimension(
    source_df=processes,
    existing_df=existing_project_type,
    business_key="ProjectTypeID",
    surrogate_key="ProjectTypeKey",
    columns=[
        "ProjectTypeID",
        "ProjectType"
    ]
)

print("dim_project_type created.")

# DIM_PRIORITY

existing_priority = load_existing_dimension(
    "dim_priority"
)

dim_priority = generate_dimension(
    source_df=priorities,
    existing_df=existing_priority,
    business_key="PriorityID",
    surrogate_key="PriorityKey",
    columns=[
        "PriorityID",
        "Priority"
    ]
)

print("dim_priority created.")

# DIM_MILESTONE

existing_milestone = load_existing_dimension(
    "dim_milestone"
)

dim_milestone = generate_dimension(
    source_df=milestones,
    existing_df=existing_milestone,
    business_key="MilestoneID",
    surrogate_key="MilestoneKey",
    columns=[
        "MilestoneID",
        "Milestone"
    ]
)

print("dim_milestone created.")

# DIM_PROJECT SOURCE

worklists["ProjectOwnerID"] = pd.to_numeric(worklists["ProjectOwner"], errors="coerce")

project_source = worklists.merge(
    dim_employee[["EmployeeID", "EmployeeName"]],
    left_on="ProjectOwnerID",
    right_on="EmployeeID",
    how="left"
)

project_source["ProjectOwner"] = project_source["EmployeeName"].combine_first(project_source["ProjectOwner"].astype(str))

project_source = project_source.merge(
    dim_project_type[
        [
            "ProjectTypeKey",
            "ProjectTypeID",
            "ProjectType"
        ]
    ],
    left_on="ProcessId",
    right_on="ProjectTypeID",
    how="left"
)

# DIM_PROJECT

existing_project = load_existing_dimension(
    "dim_project"
)

dim_project = generate_dimension(
    source_df=project_source,
    existing_df=existing_project,
    business_key="ProjectID",
    surrogate_key="ProjectKey",
    columns=[
        "ProjectID",
        "ProjectName",
        "ProjectOwner",
        "ProcessId",
        "ProjectTypeKey",
        "ProjectType",
        "start_date",
        "end_date"
    ]
)

print("dim_project created.")

# FACT TABLE
# BASE TABLE = CHARTS

print("=" * 60)
print("Creating Fact Table")
print("=" * 60)

fact = charts.copy()

# TASK DETAILS

task_details = (
    taskactivities
    .sort_values("createdAt")
    .drop_duplicates(
        subset="unique_task_no",
        keep="first"
    )[
        [
            "unique_task_no",
            "TaskName",
            "createdAt"
        ]
    ]
)

fact = fact.merge(
    task_details,
    on="unique_task_no",
    how="left",
    suffixes=("_chart", "_task")
)

# keep TaskActivity created date

fact.rename(
    columns={
        "createdAt_task": "TaskCreatedAt"
    },
    inplace=True
)

# keep Charts created date

fact.rename(
    columns={
        "createdAt_chart": "createdAt"
    },
    inplace=True
)

# Resolve the task name from whichever source has a value
for suffix in ["_chart", "_task"]:
    chart_name_col = f"TaskName{suffix}"
    if chart_name_col in fact.columns:
        fact["TaskName"] = fact[chart_name_col]
        break

if "TaskName" not in fact.columns:
    fact["TaskName"] = pd.NA

fact.drop(
    columns=[c for c in fact.columns if c.startswith("TaskName_")],
    errors="ignore",
    inplace=True
)
# EMPLOYEE LOOKUP

fact = fact.merge(
    dim_employee[
        [
            "EmployeeID",
            "EmployeeKey"
        ]
    ],
    left_on="assignee_id",
    right_on="EmployeeID",
    how="left"
)

# PROJECT LOOKUP

fact = fact.merge(
    dim_project[
        [
            "ProjectID",
            "ProjectKey"
        ]
    ],
    left_on="WorklistId",
    right_on="ProjectID",
    how="left"
)

# PROJECT TYPE LOOKUP

fact = fact.merge(
    dim_project_type[
        [
            "ProjectTypeID",
            "ProjectTypeKey"
        ]
    ],
    left_on="ProcessId",
    right_on="ProjectTypeID",
    how="left"
)

# PRIORITY LOOKUP

fact = fact.merge(
    dim_priority[
        [
            "PriorityID",
            "PriorityKey"
        ]
    ],
    left_on="PriorityId",
    right_on="PriorityID",
    how="left"
)

# CURRENT MILESTONE
# (CURRENT STATUS FROM CHARTS)

fact = fact.merge(
    dim_milestone[
        [
            "MilestoneID",
            "MilestoneKey"
        ]
    ],
    left_on="MilestoneId",
    right_on="MilestoneID",
    how="left"
)

print("Dimension lookups completed.")

# ESTIMATED HOURS

fact = fact.merge(
    taskactivities[
        ["unique_task_no", "estimation"]
    ].rename(
        columns={"estimation": "TaskActivityEstimation"}
    ),
    on="unique_task_no",
    how="left"
)

fact["EstimatedHours"] = pd.to_numeric(
    fact["estimation"],
    errors="coerce"
)

fact["EstimatedHours"] = (
    fact["EstimatedHours"]
    .combine_first(
        pd.to_numeric(
            fact["TaskActivityEstimation"],
            errors="coerce"
        )
    )
)

fact.drop(
    columns=["TaskActivityEstimation"],
    errors="ignore",
    inplace=True
)

# ESTIMATION UPDATED DATE

ta_est = taskactivities[
    taskactivities["estimation"].notna() &
    (taskactivities["estimation"].astype(str).str.strip() != "")
].copy()

ta_est["updated_date"] = pd.to_datetime(
    ta_est["updated_task_at"], errors="coerce"
).fillna(
    pd.to_datetime(ta_est["updatedAt"], errors="coerce")
)

est_date_ta = (
    ta_est.sort_values("updated_date")
    .groupby("unique_task_no", as_index=False)["updated_date"]
    .last()
    .rename(columns={"updated_date": "EstimationUpdatedDate"})
)

charts_est = dfs["Charts"][
    dfs["Charts"]["estimation"].notna() &
    (dfs["Charts"]["estimation"].astype(str).str.strip() != "")
].copy()

charts_est["EstimationUpdatedDate"] = pd.to_datetime(
    charts_est["updatedAt"], errors="coerce"
).fillna(
    pd.to_datetime(charts_est["createdAt"], errors="coerce")
)

est_date_combined = pd.concat(
    [est_date_ta, charts_est[["unique_task_no", "EstimationUpdatedDate"]]],
    ignore_index=True
).dropna(subset=["EstimationUpdatedDate"])

est_date_final = (
    est_date_combined
    .sort_values("EstimationUpdatedDate")
    .groupby("unique_task_no", as_index=False)
    .last()
)

fact = fact.merge(
    est_date_final,
    on="unique_task_no",
    how="left"
)

# DUE DATE

fact["DueDate"] = pd.to_datetime(
    fact["end_date"],
    errors="coerce"
)

# ACTUAL HOURS

charts_id_map = dfs["Charts"][["id", "unique_task_no"]].drop_duplicates().copy()
loghours_clean = loghours.copy()

loghours_clean["task_id_int"] = pd.to_numeric(loghours_clean["task_id"], errors="coerce")
charts_id_map["id_int"] = pd.to_numeric(charts_id_map["id"], errors="coerce")

loghours_with_task = loghours_clean.merge(
    charts_id_map,
    left_on="task_id_int",
    right_on="id_int",
    how="inner"
)

if "hours_calc" in loghours_with_task.columns:
    loghours_with_task["hours_num"] = pd.to_numeric(
        loghours_with_task["hours_calc"], errors="coerce"
    ).fillna(0)
else:
    loghours_with_task["hours_num"] = loghours_with_task["hours"].apply(hhmm_to_decimal).fillna(0)

actual_hours = (
    loghours_with_task
    .groupby("unique_task_no", as_index=False)["hours_num"]
    .sum()
)

actual_hours.rename(
    columns={"hours_num": "ActualHours"},
    inplace=True
)

fact = fact.merge(
    actual_hours,
    on="unique_task_no",
    how="left"
)

fact["ActualHours"] = fact["ActualHours"].fillna(0)

# FIRST COMPLETION DATE
# (FIRST TIME MILESTONE BECAME 6 IN TASK ACTIVITIES)

completion_sources = []

taskactivities["MilestoneId_num"] = pd.to_numeric(taskactivities["MilestoneId"], errors="coerce")

ta_m6 = taskactivities[
    taskactivities["MilestoneId_num"] == 6
].copy()

ta_m6["CompletionDate"] = pd.to_datetime(
    ta_m6["updated_task_at"], errors="coerce"
).fillna(
    pd.to_datetime(ta_m6["updatedAt"], errors="coerce")
)

completion_from_activities = ta_m6[
    ["unique_task_no", "CompletionDate"]
].dropna(subset=["CompletionDate"])

completion_sources.append(completion_from_activities)

if "updatedAt" in charts.columns:
    charts["MilestoneId_num"] = pd.to_numeric(charts["MilestoneId"], errors="coerce")
    completion_from_charts = (
        charts[
            charts["MilestoneId_num"] == 6
        ][["unique_task_no", "updatedAt"]]
        .copy()
    )
    completion_from_charts.rename(
        columns={"updatedAt": "CompletionDate"},
        inplace=True
    )
    completion_sources.append(completion_from_charts)

completion = pd.concat(
    completion_sources,
    ignore_index=True
)

completion["CompletionDate"] = pd.to_datetime(
    completion["CompletionDate"],
    errors="coerce"
)

completion = (
    completion
    .sort_values("CompletionDate")
    .groupby("unique_task_no", as_index=False)
    .first()
)

fact = fact.merge(
    completion,
    on="unique_task_no",
    how="left"
)

# BUSINESS FLAGS

# Current task status from Charts (MilestoneId == 6)
fact["MilestoneId_num"] = pd.to_numeric(fact["MilestoneId"], errors="coerce")
fact["CompletedFlag"] = (
    fact["MilestoneId_num"] == 6
).astype(int)

# Completion date only valid for tasks currently completed
fact["CompletionDate"] = fact["CompletionDate"].where(
    fact["CompletedFlag"].eq(1),
    pd.NaT
)

# Resolution days calculation for completed tasks
fact["ResolutionDays"] = (
    (fact["CompletionDate"] - fact["TaskCreatedAt"])
    .dt.days
    .where(fact["CompletedFlag"].eq(1))
)

# Overdue = incomplete tasks (MilestoneId != 6) where due date < current date
today = pd.Timestamp.today().normalize()

fact["OverdueFlag"] = (
    (fact["CompletedFlag"] == 0)
    & (fact["DueDate"].notna())
    & (fact["DueDate"] < today)
).astype(int)

# On time completion = completed tasks where completion date <= due date
fact["OnTimeFlag"] = (
    (fact["CompletedFlag"] == 1)
    & (fact["DueDate"].notna())
    & (fact["CompletionDate"].notna())
    & (fact["CompletionDate"] <= fact["DueDate"])
).astype(int)

# Completed tasks with valid due date (denominator for KPI-007)
fact["CompletedWithDueDateFlag"] = (
    (fact["CompletedFlag"] == 1)
    & (fact["DueDate"].notna())
).astype(int)

print("Business columns calculated successfully.")

# FINAL FACT TABLE

fact.rename(
    columns={
        "unique_task_no": "TaskID"
    },
    inplace=True
)

if "TaskName" not in fact.columns:
    for suffix in ["_chart", "_task"]:
        col = f"TaskName{suffix}"
        if col in fact.columns:
            fact["TaskName"] = fact[col]
            break

if "TaskName" not in fact.columns:
    fact["TaskName"] = pd.NA

fact.drop(
    columns=[c for c in fact.columns if c.startswith("TaskName") and c != "TaskName"],
    errors="ignore",
    inplace=True
)

if "createdAt" not in fact.columns:
    fact["createdAt"] = fact.get("TaskCreatedAt", pd.NaT)

if "EstimationUpdatedDate" not in fact.columns:
    fact["EstimationUpdatedDate"] = pd.NaT

task_id_col = "TaskID" if "TaskID" in fact.columns else "unique_task_no"

fact_tasks = fact[
    [
        task_id_col,
        "TaskName",
        "EmployeeKey",
        "ProjectKey",
        "ProjectTypeKey",
        "PriorityKey",
        "MilestoneKey",
        "TaskCreatedAt",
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
].copy()

fact_tasks.rename(
    columns={
        task_id_col: "TaskID"
    },
    inplace=True
)

fact_tasks.drop_duplicates(
    subset="TaskID",
    inplace=True
)

print("Fact table created successfully.")

# INCREMENTAL FACT LOAD

existing_fact = pd.DataFrame()

if inspector.has_table(
    "fact_tasks",
    schema="silver"
):

    existing_fact = pd.read_sql(
        'SELECT * FROM silver."fact_tasks"',
        target_engine
    )

if not existing_fact.empty:

    existing_fact = existing_fact[
        ~existing_fact["TaskID"].isin(
            fact_tasks["TaskID"]
        )
    ]

    fact_tasks = pd.concat(
        [
            existing_fact,
            fact_tasks
        ],
        ignore_index=True
    )

print("Incremental Fact Load Completed.")

# WRITE DIMENSION TABLES

dim_employee.to_sql(
    "dim_employee",
    target_engine,
    schema="silver",
    if_exists="replace",
    index=False
)

dim_project_type.to_sql(
    "dim_project_type",
    target_engine,
    schema="silver",
    if_exists="replace",
    index=False
)

dim_priority.to_sql(
    "dim_priority",
    target_engine,
    schema="silver",
    if_exists="replace",
    index=False
)

dim_milestone.to_sql(
    "dim_milestone",
    target_engine,
    schema="silver",
    if_exists="replace",
    index=False
)

dim_project.to_sql(
    "dim_project",
    target_engine,
    schema="silver",
    if_exists="replace",
    index=False
)

print("Dimension tables loaded.")

# WRITE FACT TABLE

fact_tasks.to_sql(
    "fact_tasks",
    target_engine,
    schema="silver",
    if_exists="replace",
    index=False
)

print("Fact table loaded.")

# VALIDATION

print("=" * 60)
print("SILVER LAYER CREATED SUCCESSFULLY")
print("=" * 60)

print("\nTables Loaded:\n")

print("[OK] dim_employee")
print("[OK] dim_project_type")
print("[OK] dim_priority")
print("[OK] dim_milestone")
print("[OK] dim_project")
print("[OK] fact_tasks")

print("\nValidation\n")

print("Employees :", len(dim_employee))
print("Projects :", len(dim_project))
print("Tasks :", len(fact_tasks))

print(
    "Completed Tasks :",
    fact_tasks["CompletedFlag"].sum()
)

print(
    "Overdue Tasks :",
    fact_tasks["OverdueFlag"].sum()
)

print(
    "On Time Tasks :",
    fact_tasks["OnTimeFlag"].sum()
)

print(
    "Tasks with Due Date :",
    fact_tasks["DueDate"].notna().sum()
)

print(
    "Tasks with Completion Date :",
    fact_tasks["CompletionDate"].notna().sum()
)

print(
    "Tasks with Estimation Updated Date :",
    fact_tasks["EstimationUpdatedDate"].notna().sum()
)

print(
    "Tasks with Actual Hours :",
    (fact_tasks["ActualHours"] > 0).sum()
)

print("=" * 60)
print("Silver Pipeline Completed Successfully")
print("=" * 60)