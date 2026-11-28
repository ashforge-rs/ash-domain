//! `Filter::matches` agrees with SQL.
//!
//! The in-memory layer, and any store with no query language, filters rows with
//! `Filter::matches`; a SQL store translates the same `Filter` into a `WHERE`
//! clause. Both must return the same rows, or the same read gives different
//! answers on different stores. This test generates random filters over random
//! rows — including nulls, empty `IN` lists, `NULL` inside `IN`, and nested
//! `NOT` — and checks that `matches` selects exactly the rows SQLite selects.
//!
//! Values are generated with the column's own type, as `filter!` enforces:
//! comparing values of different types is "unknown" in `Filter` but ordered by
//! type in SQLite, so mixed-type filters are out of scope here.

use ash_domain::{CompareOp, Filter, Record, Value};
use sqlx::sqlite::SqlitePoolOptions;
use sqlx::{Row, SqlitePool};

/// A small deterministic generator (xorshift64*), so a failure reproduces.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

#[derive(Clone, Copy)]
enum Col {
    Num,
    Text,
    Flag,
}

const COLS: [(Col, &str); 3] = [(Col::Num, "num"), (Col::Text, "text"), (Col::Flag, "flag")];

fn value(rng: &mut Rng, col: Col, null_percent: u64) -> Value {
    if rng.chance(null_percent) {
        return Value::Null;
    }
    match col {
        Col::Num => Value::Int(rng.below(7) as i64 - 3),
        Col::Text => Value::from(["a", "b", "c", "ab"][rng.below(4) as usize]),
        Col::Flag => Value::Bool(rng.chance(50)),
    }
}

fn filter(rng: &mut Rng, depth: u32) -> Filter {
    let leaf = depth == 0 || rng.chance(40);
    if leaf {
        let (col, name) = COLS[rng.below(3) as usize];
        return match rng.below(4) {
            0 => Filter::is_null(name),
            1 => {
                let n = rng.below(4) as usize;
                Filter::is_in(
                    name,
                    (0..n).map(|_| value(rng, col, 15)).collect::<Vec<_>>(),
                )
            }
            _ => {
                let op = [
                    CompareOp::Eq,
                    CompareOp::Ne,
                    CompareOp::Lt,
                    CompareOp::Lte,
                    CompareOp::Gt,
                    CompareOp::Gte,
                ][rng.below(6) as usize];
                Filter::Compare {
                    attribute: name.into(),
                    op,
                    value: value(rng, col, 10),
                }
            }
        };
    }
    match rng.below(3) {
        0 => Filter::And((0..rng.below(4)).map(|_| filter(rng, depth - 1)).collect()),
        1 => Filter::Or((0..rng.below(4)).map(|_| filter(rng, depth - 1)).collect()),
        _ => Filter::Not(Box::new(filter(rng, depth - 1))),
    }
}

/// A bind parameter, or a `NULL` literal so SQL's own null rules apply.
fn placeholder(v: &Value, binds: &mut Vec<Value>) -> &'static str {
    if v.is_null() {
        "NULL"
    } else {
        binds.push(v.clone());
        "?"
    }
}

fn to_sql(f: &Filter, binds: &mut Vec<Value>) -> String {
    let join = |fs: &[Filter], sep: &str, binds: &mut Vec<Value>| {
        fs.iter()
            .map(|f| format!("({})", to_sql(f, binds)))
            .collect::<Vec<_>>()
            .join(sep)
    };
    match f {
        Filter::Compare {
            attribute,
            op,
            value,
        } => format!("{attribute} {} {}", op.as_sql(), placeholder(value, binds)),
        Filter::In { values, .. } if values.is_empty() => "0".into(),
        Filter::In { attribute, values } => {
            let marks: Vec<_> = values.iter().map(|v| placeholder(v, binds)).collect();
            format!("{attribute} IN ({})", marks.join(", "))
        }
        Filter::IsNull { attribute } => format!("{attribute} IS NULL"),
        Filter::And(fs) if fs.is_empty() => "1".into(),
        Filter::And(fs) => join(fs, " AND ", binds),
        Filter::Or(fs) if fs.is_empty() => "0".into(),
        Filter::Or(fs) => join(fs, " OR ", binds),
        Filter::Not(f) => format!("NOT ({})", to_sql(f, binds)),
        Filter::Related { .. } => unreachable!("not generated"),
    }
}

async fn sql_ids(pool: &SqlitePool, f: &Filter) -> Vec<i64> {
    let mut binds = Vec::new();
    let sql = format!(
        "SELECT id FROM t WHERE {} ORDER BY id",
        to_sql(f, &mut binds)
    );
    let mut q = sqlx::query(&sql);
    for b in binds {
        q = match b {
            Value::Int(i) => q.bind(i),
            Value::Str(s) => q.bind(s),
            Value::Bool(b) => q.bind(b as i64),
            other => unreachable!("not generated: {other:?}"),
        };
    }
    q.fetch_all(pool)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|r| r.get::<i64, _>("id"))
        .collect()
}

#[tokio::test]
async fn matches_agrees_with_sqlite() {
    for seed in [
        0x9E37_79B9_7F4A_7C15,
        0xD1B5_4A32_D192_ED03,
        0x8CB9_2BA7_2F3D_8DD7,
        42,
    ] {
        check_seed(seed).await;
    }
}

async fn check_seed(seed: u64) {
    let mut rng = Rng(seed);
    let pool = SqlitePoolOptions::new()
        .connect("sqlite::memory:")
        .await
        .unwrap();
    sqlx::query("CREATE TABLE t (id INTEGER PRIMARY KEY, num INTEGER, text TEXT, flag INTEGER)")
        .execute(&pool)
        .await
        .unwrap();

    let mut rows: Vec<(i64, Record)> = Vec::new();
    for id in 0..60 {
        let num = value(&mut rng, Col::Num, 20);
        let text = value(&mut rng, Col::Text, 20);
        let flag = value(&mut rng, Col::Flag, 20);
        let as_sql = |v: &Value| match v {
            Value::Bool(b) => Some(*b as i64),
            Value::Int(i) => Some(*i),
            _ => None,
        };
        sqlx::query("INSERT INTO t (id, num, text, flag) VALUES (?, ?, ?, ?)")
            .bind(id)
            .bind(as_sql(&num))
            .bind(text.as_str().map(str::to_string))
            .bind(as_sql(&flag))
            .execute(&pool)
            .await
            .unwrap();
        let mut rec = Record::new();
        rec.insert("num", num);
        rec.insert("text", text);
        rec.insert("flag", flag);
        rows.push((id, rec));
    }

    for case in 0..2_000 {
        let f = filter(&mut rng, 3);
        let ours: Vec<i64> = rows
            .iter()
            .filter(|(_, r)| f.matches(r))
            .map(|(id, _)| *id)
            .collect();
        let theirs = sql_ids(&pool, &f).await;
        assert_eq!(ours, theirs, "seed {seed:#x}, case {case}: {f:?}");
    }
}
