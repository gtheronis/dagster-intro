{{ config(tags=["daily"]) }}

with source as (
    select * from {{ source('raw_github', 'issues') }}
)

select
    id,
    number,
    title,
    state,
    state_reason,
    draft,
    locked,

    -- author
    user__login         as author_login,
    user__id            as author_id,
    user__type          as author_type,

    -- assignee (single, not the assignees child table)
    assignee__login     as assignee_login,

    -- milestone
    milestone__number   as milestone_number,
    milestone__title    as milestone_title,

    -- reactions summary
    reactions__total_count  as reaction_count,
    reactions__heart        as reactions_heart,
    reactions__rocket       as reactions_rocket,
    reactions__eyes         as reactions_eyes,
    comments,

    -- distinguish issues from pull requests
    pull_request__url is not null   as is_pull_request,
    pull_request__merged_at         as pr_merged_at,

    -- timestamps
    created_at,
    updated_at,
    closed_at,

    -- dlt metadata
    _dlt_id,
    _dlt_load_id

from source
