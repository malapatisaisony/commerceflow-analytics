with totals as (
    select count(*) as products, count(distinct product_id) as unique_products,
           countif(inventory_status = 'MISSING') as missing_products,
           sum(available_quantity) as quantity
    from {{ ref('mart_product_inventory_v2') }}
), inventory as (
    select count(*) as products, sum(available_quantity) as quantity
    from {{ ref('stg_inventory_api_v2') }}
)
select t.* from totals t cross join inventory i
where t.products != 20 or t.unique_products != 20 or t.missing_products != 0 or i.products != 20
   or t.quantity is distinct from i.quantity
