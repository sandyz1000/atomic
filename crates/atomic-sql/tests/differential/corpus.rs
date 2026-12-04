//! Hand-written queries. TPC-H-shaped queries run over the generated TPC-H tables; edge queries
//! are templates expanded over every awkward table (`{t}`).

use super::compare::Order;
use super::compare::Order::{Total, Unordered};

pub struct Query {
    pub name: &'static str,
    pub sql: &'static str,
    pub order: Order,
}

const fn q(name: &'static str, sql: &'static str, order: Order) -> Query {
    Query { name, sql, order }
}

pub const TPCH: &[Query] = &[
    q(
        "scan_filter_project",
        "SELECT l_orderkey, l_extendedprice * (1 - l_discount) AS net FROM lineitem WHERE l_quantity > 25 AND l_shipmode IN ('AIR', 'RAIL')",
        Unordered,
    ),
    q(
        "q1_pricing_summary",
        "SELECT l_returnflag, l_linestatus, sum(l_quantity) AS sum_qty, sum(l_extendedprice) AS sum_base, sum(l_extendedprice * (1 - l_discount)) AS sum_disc, sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge, avg(l_quantity) AS avg_qty, avg(l_extendedprice) AS avg_price, avg(l_discount) AS avg_disc, count(*) AS cnt FROM lineitem WHERE l_shipdate <= date '1998-09-02' GROUP BY l_returnflag, l_linestatus ORDER BY l_returnflag, l_linestatus",
        Total,
    ),
    q(
        "q2_min_cost_supplier",
        "SELECT s_acctbal, s_name, n_name, p_partkey FROM part, supplier, partsupp, nation, region WHERE p_partkey = ps_partkey AND s_suppkey = ps_suppkey AND p_size = 15 AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey AND r_name = 'EUROPE' AND ps_supplycost = (SELECT min(ps_supplycost) FROM partsupp, supplier, nation, region WHERE p_partkey = ps_partkey AND s_suppkey = ps_suppkey AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey AND r_name = 'EUROPE') ORDER BY s_acctbal DESC, n_name, s_name, p_partkey",
        Total,
    ),
    q(
        "q3_shipping_priority",
        "SELECT l_orderkey, sum(l_extendedprice * (1 - l_discount)) AS revenue, o_orderdate, o_shippriority FROM customer, orders, lineitem WHERE c_mktsegment = 'BUILDING' AND c_custkey = o_custkey AND l_orderkey = o_orderkey AND o_orderdate < date '1995-03-15' AND l_shipdate > date '1995-03-15' GROUP BY l_orderkey, o_orderdate, o_shippriority ORDER BY revenue DESC, o_orderdate, l_orderkey LIMIT 10",
        Total,
    ),
    q(
        "q4_order_priority",
        "SELECT o_orderpriority, count(*) AS order_count FROM orders WHERE o_orderdate >= date '1993-07-01' AND o_orderdate < date '1993-10-01' AND EXISTS (SELECT * FROM lineitem WHERE l_orderkey = o_orderkey AND l_commitdate < l_receiptdate) GROUP BY o_orderpriority ORDER BY o_orderpriority",
        Total,
    ),
    q(
        "q5_local_supplier",
        "SELECT n_name, sum(l_extendedprice * (1 - l_discount)) AS revenue FROM customer, orders, lineitem, supplier, nation, region WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey AND l_suppkey = s_suppkey AND c_nationkey = s_nationkey AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey AND r_name = 'ASIA' AND o_orderdate >= date '1994-01-01' AND o_orderdate < date '1995-01-01' GROUP BY n_name ORDER BY revenue DESC",
        Total,
    ),
    q(
        "q6_forecast_revenue",
        "SELECT sum(l_extendedprice * l_discount) AS revenue FROM lineitem WHERE l_shipdate >= date '1994-01-01' AND l_shipdate < date '1995-01-01' AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24",
        Total,
    ),
    q(
        "q7_volume_shipping",
        "SELECT supp_nation, cust_nation, l_year, sum(volume) AS revenue FROM (SELECT n1.n_name AS supp_nation, n2.n_name AS cust_nation, extract(year FROM l_shipdate) AS l_year, l_extendedprice * (1 - l_discount) AS volume FROM supplier, lineitem, orders, customer, nation n1, nation n2 WHERE s_suppkey = l_suppkey AND o_orderkey = l_orderkey AND c_custkey = o_custkey AND s_nationkey = n1.n_nationkey AND c_nationkey = n2.n_nationkey AND l_shipdate BETWEEN date '1995-01-01' AND date '1996-12-31') AS shipping GROUP BY supp_nation, cust_nation, l_year ORDER BY supp_nation, cust_nation, l_year",
        Total,
    ),
    q(
        "q9_product_profit",
        "SELECT nation, o_year, sum(amount) AS sum_profit FROM (SELECT n_name AS nation, extract(year FROM o_orderdate) AS o_year, l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount FROM part, supplier, lineitem, partsupp, orders, nation WHERE s_suppkey = l_suppkey AND ps_suppkey = l_suppkey AND ps_partkey = l_partkey AND p_partkey = l_partkey AND o_orderkey = l_orderkey AND s_nationkey = n_nationkey AND p_name LIKE '%green%') AS profit GROUP BY nation, o_year ORDER BY nation, o_year DESC",
        Total,
    ),
    q(
        "q10_returned_items",
        "SELECT c_custkey, c_name, sum(l_extendedprice * (1 - l_discount)) AS revenue, c_acctbal, n_name FROM customer, orders, lineitem, nation WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey AND o_orderdate >= date '1993-10-01' AND o_orderdate < date '1994-01-01' AND l_returnflag = 'R' AND c_nationkey = n_nationkey GROUP BY c_custkey, c_name, c_acctbal, n_name ORDER BY revenue DESC, c_custkey LIMIT 20",
        Total,
    ),
    q(
        "q11_important_stock",
        "SELECT ps_partkey, sum(ps_supplycost * ps_availqty) AS value FROM partsupp, supplier, nation WHERE ps_suppkey = s_suppkey AND s_nationkey = n_nationkey AND n_name = 'GERMANY' GROUP BY ps_partkey HAVING sum(ps_supplycost * ps_availqty) > (SELECT sum(ps_supplycost * ps_availqty) * 0.0001 FROM partsupp, supplier, nation WHERE ps_suppkey = s_suppkey AND s_nationkey = n_nationkey AND n_name = 'GERMANY') ORDER BY value DESC, ps_partkey",
        Total,
    ),
    q(
        "q12_shipping_modes",
        "SELECT l_shipmode, sum(CASE WHEN o_orderpriority = '1-URGENT' OR o_orderpriority = '2-HIGH' THEN 1 ELSE 0 END) AS high_line_count, sum(CASE WHEN o_orderpriority <> '1-URGENT' AND o_orderpriority <> '2-HIGH' THEN 1 ELSE 0 END) AS low_line_count FROM orders, lineitem WHERE o_orderkey = l_orderkey AND l_shipmode IN ('MAIL', 'SHIP') AND l_commitdate < l_receiptdate AND l_shipdate < l_commitdate AND l_receiptdate >= date '1994-01-01' AND l_receiptdate < date '1995-01-01' GROUP BY l_shipmode ORDER BY l_shipmode",
        Total,
    ),
    q(
        "q13_customer_distribution",
        "SELECT c_count, count(*) AS custdist FROM (SELECT c_custkey, count(o_orderkey) AS c_count FROM customer LEFT OUTER JOIN orders ON c_custkey = o_custkey AND o_comment NOT LIKE '%special%requests%' GROUP BY c_custkey) AS c_orders GROUP BY c_count ORDER BY custdist DESC, c_count DESC",
        Total,
    ),
    q(
        "q14_promotion_effect",
        "SELECT 100.00 * sum(CASE WHEN p_type LIKE 'PROMO%' THEN l_extendedprice * (1 - l_discount) ELSE 0 END) / sum(l_extendedprice * (1 - l_discount)) AS promo_revenue FROM lineitem, part WHERE l_partkey = p_partkey AND l_shipdate >= date '1995-09-01' AND l_shipdate < date '1995-10-01'",
        Total,
    ),
    q(
        "q15_top_supplier",
        "WITH revenue AS (SELECT l_suppkey AS supplier_no, sum(l_extendedprice * (1 - l_discount)) AS total_revenue FROM lineitem WHERE l_shipdate >= date '1996-01-01' AND l_shipdate < date '1996-04-01' GROUP BY l_suppkey) SELECT s_suppkey, s_name, total_revenue FROM supplier, revenue WHERE s_suppkey = supplier_no AND abs(total_revenue - (SELECT max(total_revenue) FROM revenue)) < 0.001 ORDER BY s_suppkey",
        Total,
    ),
    q(
        "q16_parts_supplier",
        "SELECT p_brand, p_type, p_size, count(DISTINCT ps_suppkey) AS supplier_cnt FROM partsupp, part WHERE p_partkey = ps_partkey AND p_brand <> 'Brand#45' AND p_size IN (3, 9, 14, 19, 23, 36, 45, 49) AND ps_suppkey NOT IN (SELECT s_suppkey FROM supplier WHERE s_comment LIKE '%special%requests%') GROUP BY p_brand, p_type, p_size ORDER BY supplier_cnt DESC, p_brand, p_type, p_size",
        Total,
    ),
    q(
        "q17_small_quantity",
        "SELECT sum(l_extendedprice) / 7.0 AS avg_yearly FROM lineitem, part WHERE p_partkey = l_partkey AND p_brand = 'Brand#23' AND p_container = 'MED BAG' AND l_quantity < (SELECT 0.2 * avg(l_quantity) FROM lineitem WHERE l_partkey = p_partkey)",
        Total,
    ),
    q(
        "q18_large_volume",
        "SELECT c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice, sum(l_quantity) FROM customer, orders, lineitem WHERE o_orderkey IN (SELECT l_orderkey FROM lineitem GROUP BY l_orderkey HAVING sum(l_quantity) > 150) AND c_custkey = o_custkey AND o_orderkey = l_orderkey GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice ORDER BY o_totalprice DESC, o_orderdate, o_orderkey LIMIT 100",
        Total,
    ),
    q(
        "q19_discounted_revenue",
        "SELECT sum(l_extendedprice * (1 - l_discount)) AS revenue FROM lineitem, part WHERE (p_partkey = l_partkey AND p_brand = 'Brand#12' AND p_container IN ('SM CASE', 'SM BOX') AND l_quantity >= 1 AND l_quantity <= 11 AND p_size BETWEEN 1 AND 5 AND l_shipmode IN ('AIR', 'REG AIR') AND l_shipinstruct = 'DELIVER IN PERSON') OR (p_partkey = l_partkey AND p_brand = 'Brand#23' AND p_container IN ('MED BAG', 'LG PACK') AND l_quantity >= 10 AND l_quantity <= 20 AND p_size BETWEEN 1 AND 10 AND l_shipmode IN ('AIR', 'REG AIR') AND l_shipinstruct = 'DELIVER IN PERSON')",
        Total,
    ),
    q(
        "q20_potential_promotion",
        "SELECT s_name, s_acctbal FROM supplier, nation WHERE s_suppkey IN (SELECT ps_suppkey FROM partsupp WHERE ps_partkey IN (SELECT p_partkey FROM part WHERE p_name LIKE 'green%') AND ps_availqty > (SELECT 0.5 * sum(l_quantity) FROM lineitem WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey AND l_shipdate >= date '1994-01-01' AND l_shipdate < date '1995-01-01')) AND s_nationkey = n_nationkey AND n_name = 'CANADA' ORDER BY s_name",
        Total,
    ),
    q(
        "q21_waiting_suppliers",
        "SELECT s_name, count(*) AS numwait FROM supplier, lineitem l1, orders, nation WHERE s_suppkey = l1.l_suppkey AND o_orderkey = l1.l_orderkey AND o_orderstatus = 'F' AND l1.l_receiptdate > l1.l_commitdate AND EXISTS (SELECT * FROM lineitem l2 WHERE l2.l_orderkey = l1.l_orderkey AND l2.l_suppkey <> l1.l_suppkey) AND NOT EXISTS (SELECT * FROM lineitem l3 WHERE l3.l_orderkey = l1.l_orderkey AND l3.l_suppkey <> l1.l_suppkey AND l3.l_receiptdate > l3.l_commitdate) AND s_nationkey = n_nationkey AND n_name = 'SAUDI ARABIA' GROUP BY s_name ORDER BY numwait DESC, s_name",
        Total,
    ),
    q(
        "q22_global_sales",
        "SELECT cntrycode, count(*) AS numcust, sum(c_acctbal) AS totacctbal FROM (SELECT substring(c_phone, 1, 2) AS cntrycode, c_acctbal FROM customer WHERE substring(c_phone, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17') AND c_acctbal > (SELECT avg(c_acctbal) FROM customer WHERE c_acctbal > 0.00 AND substring(c_phone, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17')) AND NOT EXISTS (SELECT * FROM orders WHERE o_custkey = c_custkey)) AS custsale GROUP BY cntrycode ORDER BY cntrycode",
        Total,
    ),
    q(
        "count_distinct_group",
        "SELECT l_shipmode, count(DISTINCT l_suppkey) AS suppliers, count(DISTINCT l_orderkey) AS orders FROM lineitem GROUP BY l_shipmode",
        Unordered,
    ),
    q(
        "min_max_strings",
        "SELECT n_regionkey, min(n_name), max(n_name), count(*) FROM nation GROUP BY n_regionkey",
        Unordered,
    ),
    q(
        "left_join_nation",
        "SELECT n_name, r_name FROM nation LEFT JOIN region ON n_regionkey = r_regionkey AND r_name = 'ASIA'",
        Unordered,
    ),
    q(
        "right_join_orders",
        "SELECT c_custkey, o_orderkey FROM orders RIGHT JOIN customer ON o_custkey = c_custkey",
        Unordered,
    ),
    q(
        "full_join_keys",
        "SELECT c.c_custkey, o.o_orderkey FROM customer c FULL OUTER JOIN orders o ON c.c_custkey = o.o_custkey AND o.o_orderstatus = 'F'",
        Unordered,
    ),
    q(
        "semi_exists",
        "SELECT c_custkey FROM customer WHERE EXISTS (SELECT 1 FROM orders WHERE o_custkey = c_custkey AND o_totalprice > 40000)",
        Unordered,
    ),
    q(
        "anti_not_exists",
        "SELECT c_custkey FROM customer WHERE NOT EXISTS (SELECT 1 FROM orders WHERE o_custkey = c_custkey)",
        Unordered,
    ),
    q(
        "semi_in",
        "SELECT s_suppkey FROM supplier WHERE s_nationkey IN (SELECT n_nationkey FROM nation WHERE n_regionkey = 2)",
        Unordered,
    ),
    q(
        "anti_not_in",
        "SELECT s_suppkey FROM supplier WHERE s_nationkey NOT IN (SELECT n_nationkey FROM nation WHERE n_regionkey = 2)",
        Unordered,
    ),
    q(
        "anti_not_in_nullable",
        "SELECT n_nationkey FROM nation WHERE n_name NOT IN (SELECT s_comment FROM supplier)",
        Unordered,
    ),
    q(
        "order_limit_offset",
        "SELECT o_orderkey, o_totalprice FROM orders ORDER BY o_totalprice DESC, o_orderkey LIMIT 15 OFFSET 5",
        Total,
    ),
    q(
        "order_nulls",
        "SELECT o_orderkey, o_comment FROM orders ORDER BY o_comment NULLS FIRST, o_orderkey LIMIT 30",
        Total,
    ),
    q(
        "union_all",
        "SELECT c_custkey AS k FROM customer WHERE c_nationkey = 1 UNION ALL SELECT s_suppkey FROM supplier",
        Unordered,
    ),
    q(
        "union_distinct",
        "SELECT c_nationkey FROM customer UNION SELECT s_nationkey FROM supplier",
        Unordered,
    ),
    q(
        "intersect",
        "SELECT c_nationkey FROM customer INTERSECT SELECT s_nationkey FROM supplier",
        Unordered,
    ),
    q(
        "except",
        "SELECT n_nationkey FROM nation EXCEPT SELECT c_nationkey FROM customer WHERE c_acctbal > 5000",
        Unordered,
    ),
    q(
        "distinct",
        "SELECT DISTINCT o_orderpriority, o_orderstatus FROM orders",
        Unordered,
    ),
    q(
        "window_row_number",
        "SELECT o_orderkey, o_custkey, row_number() OVER (PARTITION BY o_custkey ORDER BY o_orderdate, o_orderkey) AS rn FROM orders",
        Unordered,
    ),
    q(
        "window_sum_partition",
        "SELECT o_orderkey, o_custkey, sum(o_totalprice) OVER (PARTITION BY o_custkey) AS cust_total, count(*) OVER (PARTITION BY o_orderpriority) AS prio_cnt FROM orders",
        Unordered,
    ),
    q(
        "window_running_sum",
        "SELECT o_orderkey, sum(o_totalprice) OVER (ORDER BY o_orderkey ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS moving FROM orders",
        Unordered,
    ),
    q(
        "window_rank",
        "SELECT o_orderkey, rank() OVER (PARTITION BY o_orderpriority ORDER BY o_totalprice DESC, o_orderkey) AS rk FROM orders",
        Unordered,
    ),
    q(
        "window_topn",
        "SELECT * FROM (SELECT o_custkey, o_orderkey, row_number() OVER (PARTITION BY o_custkey ORDER BY o_totalprice DESC, o_orderkey) AS rn FROM orders) t WHERE rn <= 2",
        Unordered,
    ),
    q(
        "scalar_subquery_filter",
        "SELECT o_orderkey FROM orders WHERE o_totalprice > (SELECT avg(o_totalprice) FROM orders)",
        Unordered,
    ),
    q(
        "scalar_subquery_select",
        "SELECT c_custkey, (SELECT count(*) FROM orders WHERE o_custkey = c_custkey) AS n_orders FROM customer",
        Unordered,
    ),
    q(
        "case_expression",
        "SELECT o_orderkey, CASE WHEN o_totalprice > 30000 THEN 'big' WHEN o_totalprice > 10000 THEN 'mid' ELSE 'small' END AS size FROM orders",
        Unordered,
    ),
    q(
        "string_functions",
        "SELECT c_custkey, upper(c_name), substring(c_phone, 1, 2), length(c_comment), lower(c_mktsegment) || '-' || trim(c_name), replace(c_phone, '-', '') FROM customer",
        Unordered,
    ),
    q(
        "date_functions",
        "SELECT extract(year FROM o_orderdate) AS y, extract(month FROM o_orderdate) AS m, date_trunc('month', o_orderdate) AS d, count(*) FROM orders GROUP BY 1, 2, 3",
        Unordered,
    ),
    q(
        "coalesce_nullif",
        "SELECT o_orderkey, coalesce(o_comment, 'none'), nullif(o_orderstatus, 'F') FROM orders",
        Unordered,
    ),
    q(
        "decimal_agg",
        "SELECT c_nationkey, sum(c_acctbal), avg(c_acctbal), min(c_acctbal), max(c_acctbal) FROM customer GROUP BY c_nationkey",
        Unordered,
    ),
    q(
        "rollup",
        "SELECT l_returnflag, l_linestatus, sum(l_quantity), count(*) FROM lineitem GROUP BY ROLLUP(l_returnflag, l_linestatus)",
        Unordered,
    ),
    q(
        "having",
        "SELECT o_custkey, count(*) AS c FROM orders GROUP BY o_custkey HAVING count(*) > 3",
        Unordered,
    ),
    q(
        "statistics",
        "SELECT l_returnflag, stddev(l_extendedprice), var_samp(l_quantity), median(l_discount), bool_and(l_quantity > 0) FROM lineitem GROUP BY l_returnflag",
        Unordered,
    ),
    q(
        "self_join_nested_loop",
        "SELECT a.n_nationkey, b.n_nationkey FROM nation a JOIN nation b ON a.n_nationkey < b.n_nationkey AND a.n_regionkey = b.n_regionkey + 1",
        Unordered,
    ),
    q(
        "left_nested_loop",
        "SELECT a.n_nationkey, b.r_regionkey FROM nation a LEFT JOIN region b ON a.n_nationkey < b.r_regionkey",
        Unordered,
    ),
    q(
        "full_nested_loop",
        "SELECT a.r_regionkey, b.n_nationkey FROM region a FULL JOIN nation b ON a.r_regionkey > b.n_nationkey",
        Unordered,
    ),
    q(
        "cross_join",
        "SELECT count(*), sum(r_regionkey + n_nationkey) FROM region CROSS JOIN nation",
        Total,
    ),
    q(
        "join_then_window",
        "SELECT c_custkey, o_orderkey, rank() OVER (PARTITION BY c_custkey ORDER BY o_orderkey) FROM customer JOIN orders ON c_custkey = o_custkey",
        Unordered,
    ),
    q(
        "agg_over_join_order",
        "SELECT n_name, count(*) AS c FROM customer JOIN nation ON c_nationkey = n_nationkey GROUP BY n_name ORDER BY c DESC, n_name LIMIT 5",
        Total,
    ),
    q(
        "values_clause",
        "SELECT * FROM (VALUES (1, 'a'), (2, 'b'), (3, 'c')) AS t(x, y)",
        Unordered,
    ),
    q(
        "series",
        "SELECT sum(value) FROM generate_series(1, 1000)",
        Total,
    ),
];

pub const EDGE_TABLES: &[&str] = &[
    "t_empty",
    "t_single",
    "t_allnull",
    "t_dups",
    "t_skew",
    "t_tiny",
];

/// Edge-case queries. `{t}` is replaced by each table in [`EDGE_TABLES`].
pub const EDGE: &[Query] = &[
    q("scan", "SELECT * FROM {t}", Unordered),
    q(
        "group_by",
        "SELECT k, count(*), count(v), sum(v), min(v), max(v), avg(v) FROM {t} GROUP BY k",
        Unordered,
    ),
    q(
        "global_agg",
        "SELECT count(*), sum(v), avg(v), min(s), max(s), count(DISTINCT k) FROM {t}",
        Total,
    ),
    q(
        "count_distinct",
        "SELECT k, count(DISTINCT s), count(DISTINCT v) FROM {t} GROUP BY k",
        Unordered,
    ),
    q(
        "inner_join",
        "SELECT a.id, b.id FROM {t} a JOIN {t} b ON a.k = b.k",
        Unordered,
    ),
    q(
        "left_join",
        "SELECT a.id, b.id FROM {t} a LEFT JOIN {t} b ON a.k = b.k AND b.v > 1",
        Unordered,
    ),
    q(
        "right_join",
        "SELECT a.id, b.id FROM {t} a RIGHT JOIN {t} b ON a.k = b.k AND a.v > 1",
        Unordered,
    ),
    q(
        "full_join",
        "SELECT a.id, b.id FROM {t} a FULL JOIN {t} b ON a.k = b.k AND a.v > b.v",
        Unordered,
    ),
    q(
        "join_dups",
        "SELECT a.id, b.id FROM {t} a JOIN t_dups b ON a.k = b.k",
        Unordered,
    ),
    q(
        "full_join_skew",
        "SELECT a.id, b.id FROM {t} a FULL JOIN t_skew b ON a.k = b.k",
        Unordered,
    ),
    q(
        "semi_in",
        "SELECT id FROM {t} WHERE k IN (SELECT k FROM t_dups WHERE v > 1)",
        Unordered,
    ),
    q(
        "anti_not_in",
        "SELECT id FROM {t} WHERE k NOT IN (SELECT k FROM t_dups WHERE v > 1)",
        Unordered,
    ),
    q(
        "anti_not_in_null",
        "SELECT id FROM t_dups WHERE k NOT IN (SELECT k FROM {t})",
        Unordered,
    ),
    q(
        "semi_exists",
        "SELECT id FROM {t} a WHERE EXISTS (SELECT 1 FROM t_skew b WHERE b.k = a.k AND b.v > a.v)",
        Unordered,
    ),
    q(
        "anti_not_exists",
        "SELECT id FROM {t} a WHERE NOT EXISTS (SELECT 1 FROM t_skew b WHERE b.k = a.k)",
        Unordered,
    ),
    q(
        "order_limit",
        "SELECT id, k FROM {t} ORDER BY k NULLS FIRST, id LIMIT 5",
        Total,
    ),
    q(
        "order_all",
        "SELECT id, k, v FROM {t} ORDER BY v DESC NULLS LAST, id",
        Total,
    ),
    q("distinct", "SELECT DISTINCT k, s FROM {t}", Unordered),
    q(
        "window",
        "SELECT id, row_number() OVER (PARTITION BY k ORDER BY id) AS rn, sum(v) OVER (PARTITION BY k) AS sv FROM {t}",
        Unordered,
    ),
    q(
        "window_global",
        "SELECT id, rank() OVER (ORDER BY v, id) AS rk, sum(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS m FROM {t}",
        Unordered,
    ),
    q(
        "union_all",
        "SELECT id, k FROM {t} UNION ALL SELECT id, k FROM t_dups",
        Unordered,
    ),
    q(
        "union_distinct",
        "SELECT k FROM {t} UNION SELECT k FROM t_dups",
        Unordered,
    ),
    q(
        "having",
        "SELECT k, count(*) FROM {t} GROUP BY k HAVING count(*) > 1",
        Unordered,
    ),
    q(
        "scalar_subquery",
        "SELECT id FROM {t} WHERE v > (SELECT avg(v) FROM {t})",
        Unordered,
    ),
    q(
        "correlated_scalar",
        "SELECT id FROM {t} a WHERE v > (SELECT avg(v) FROM {t} b WHERE b.k = a.k)",
        Unordered,
    ),
    q(
        "cross_join",
        "SELECT count(*) FROM {t} a CROSS JOIN t_tiny b",
        Total,
    ),
    q(
        "nested_loop",
        "SELECT a.id, b.id FROM {t} a JOIN t_tiny b ON a.v < b.v AND a.id <> b.id",
        Unordered,
    ),
    q(
        "left_nested_loop",
        "SELECT a.id, b.id FROM {t} a LEFT JOIN t_tiny b ON a.v < b.v",
        Unordered,
    ),
    q(
        "right_nested_loop",
        "SELECT a.id, b.id FROM t_tiny a RIGHT JOIN {t} b ON a.v < b.v",
        Unordered,
    ),
    q(
        "full_nested_loop",
        "SELECT a.id, b.id FROM {t} a FULL JOIN t_tiny b ON a.v < b.v",
        Unordered,
    ),
    q(
        "strings",
        "SELECT s, upper(s), length(s), s || '-' || cast(k AS varchar) FROM {t}",
        Unordered,
    ),
    q(
        "case",
        "SELECT id, CASE WHEN v IS NULL THEN 'n' WHEN v > 5 THEN 'big' ELSE 'small' END FROM {t}",
        Unordered,
    ),
    q(
        "limit_count",
        "SELECT count(*) FROM (SELECT * FROM {t} LIMIT 3)",
        Total,
    ),
    q(
        "rollup",
        "SELECT k, sum(v), count(*) FROM {t} GROUP BY ROLLUP(k)",
        Unordered,
    ),
    q(
        "statistics",
        "SELECT k, stddev(v), median(v), bool_or(v > 3) FROM {t} GROUP BY k",
        Unordered,
    ),
];

/// Edge queries that do not use `{t}`.
pub const EDGE_FIXED: &[Query] = &[
    q(
        "flags_group",
        "SELECT b, count(*) FROM t_flags GROUP BY b",
        Unordered,
    ),
    q(
        "flags_join",
        "SELECT a.id, b.id FROM t_flags a JOIN t_flags b ON a.b = b.b",
        Unordered,
    ),
    q(
        "empty_vs_empty",
        "SELECT * FROM t_empty a JOIN t_empty b ON a.id = b.id",
        Unordered,
    ),
    q(
        "empty_agg_union",
        "SELECT count(*) FROM (SELECT id FROM t_empty UNION ALL SELECT id FROM t_single)",
        Total,
    ),
];

/// Queries (by `name`, or `name@table` for edge queries) the splitter is allowed to reject, with
/// the reason. Empty means every corpus query must split and match.
pub const EXPECTED_UNSUPPORTED: &[(&str, &str)] = &[];
