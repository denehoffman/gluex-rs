//! Create small, typed scalar and counted-array inputs for the Python tests.
use froot::{CountedValues, PrimitiveSlice, TreeBranchTarget, TreeBranchValues};
use serde::Deserialize;
use std::error::Error;

#[derive(Deserialize)]
struct Column {
    name: String,
    counter: Option<usize>,
    offsets: Vec<usize>,
    #[serde(flatten)]
    values: Values,
}

#[derive(Deserialize)]
#[serde(tag = "dtype", content = "values")]
enum Values {
    #[serde(rename = "int64")]
    I64(Vec<i64>),
    #[serde(rename = "int32")]
    I32(Vec<i32>),
    #[serde(rename = "uint32")]
    U32(Vec<u32>),
    #[serde(rename = "uint64")]
    U64(Vec<u64>),
    #[serde(rename = "float32")]
    F32(Vec<f32>),
    #[serde(rename = "float64")]
    F64(Vec<String>),
}

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args().skip(1);
    let path = args.next().ok_or("missing destination")?;
    let tree_name = args.next().ok_or("missing tree name")?;
    let columns: Vec<Column> = serde_json::from_reader(std::io::stdin())?;
    let floats: Vec<_> = columns
        .iter()
        .map(|col| match &col.values {
            // JSON cannot represent nonfinite test values.
            Values::F64(v) => v
                .iter()
                .map(|n| n.parse().expect("valid test number"))
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        })
        .collect();
    let mut targets = Vec::new();
    let mut data = Vec::new();
    for (col, doubles) in columns.iter().zip(&floats) {
        let values = match &col.values {
            Values::I64(v) => PrimitiveSlice::I64(v),
            Values::I32(v) => PrimitiveSlice::I32(v),
            Values::U32(v) => PrimitiveSlice::U32(v),
            Values::U64(v) => PrimitiveSlice::U64(v),
            Values::F32(v) => PrimitiveSlice::F32(v),
            Values::F64(_) => PrimitiveSlice::F64(doubles),
        };
        let primitive = values.kind();
        if let Some(counter) = col.counter {
            targets.push((
                &col.name,
                TreeBranchTarget::Counted {
                    counter,
                    primitive,
                    inner_dimensions: &[],
                },
            ));
            data.push(TreeBranchValues::Counted(CountedValues {
                offsets: &col.offsets,
                inner_dimensions: &[],
                values,
            }));
        } else {
            targets.push((&col.name, TreeBranchTarget::Scalar(primitive)));
            data.push(TreeBranchValues::Scalar(values));
        }
    }
    let mut file = froot::create(path)?;
    let mut tree = file.create_tree_from_branches(tree_name, &targets)?;
    tree.append_branch_columns(&data)?;
    file.finish()?;
    Ok(())
}
