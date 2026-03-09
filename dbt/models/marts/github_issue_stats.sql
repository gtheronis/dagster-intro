{{ config(tags=["daily"]) }}

with issues as (
    select * from {{ ref('stg_github__issues') }}
    where not is_pull_request
),

pull_requests as (
    select * from {{ ref('stg_github__issues') }}
    where is_pull_request
)

select
    date_trunc('month', i.created_at)   as month,

    count(*)                            as total_issues,
    count(*) filter (where i.state = 'open')    as open_issues,
    count(*) filter (where i.state = 'closed')  as closed_issues,

    count(p.id)                                         as total_prs,
    count(p.id) filter (where p.pr_merged_at is not null)   as merged_prs,

    round(
        count(*) filter (where i.state = 'closed')::numeric
        / nullif(count(*), 0) * 100,
        1
    )                                   as issue_close_rate_pct

from issues i
full outer join pull_requests p
    on date_trunc('month', i.created_at) = date_trunc('month', p.created_at)

group by 1
order by 1
