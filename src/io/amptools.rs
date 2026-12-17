use std::{
    path::{Path, PathBuf},
    sync::{Arc, mpsc::Receiver},
};

use froot::{
    CountedValues, PrimitiveSlice, PrimitiveType, TreeBranchTarget as Target,
    TreeBranchValues as Values,
};

use super::{
    AMP_BEAM, AMP_FINAL_STATE, EventBatch, EventSink, LadduDataResult, RootWrite, Schema,
    WritePlan, output_indices, root_writer, sink_error,
};

/// Stream a native AmpTools TTree with four counted Float_t arrays.
pub struct AmpToolsSink {
    path: PathBuf,
    tree: String,
    names: Option<Vec<String>>,
    pol_in_beam: bool,
    writing: Option<RootWrite>,
}

impl AmpToolsSink {
    /// Infer the final state from ordered final_N columns or a single particle.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            tree: "kin".into(),
            names: None,
            pol_in_beam: false,
            writing: None,
        }
    }

    /// Select the output tree name.
    pub fn with_tree(mut self, tree: impl Into<String>) -> Self {
        self.tree = tree.into();
        self
    }

    /// Supply the output particle order explicitly.
    pub fn with_final_state_names(mut self, names: Vec<String>) -> Self {
        self.names = Some(names);
        self
    }

    /// Store Zlm polarization in the transverse beam components.
    pub fn with_pol_in_beam(mut self, enabled: bool) -> Self {
        self.pol_in_beam = enabled;
        self
    }
}

impl EventSink for AmpToolsSink {
    fn begin(&mut self, schema: Arc<Schema>, _plan: WritePlan) -> LadduDataResult<()> {
        if self.writing.is_some() {
            return Err(sink_error("AmpTools sink has already begun"));
        }
        let beam = schema
            .p4_index("beam")
            .ok_or_else(|| sink_error("missing four-vector beam"))?;
        let particles = match self.names.as_deref() {
            Some([]) => Vec::new(),
            names => output_indices(&schema, names, "AmpTools")?,
        };
        let polarization = if self.pol_in_beam {
            Some(schema.scalar_index("polarization_fraction").zip(schema.scalar_index("polarization_angle"))
                .ok_or_else(||sink_error("pol_in_beam=True requires polarization_fraction and polarization_angle"))?)
        } else {
            None
        };
        let tree = self.tree.clone();
        self.writing = Some(RootWrite::start(
            schema,
            &self.path,
            move |path, batches| write_tree(path, &tree, beam, &particles, polarization, batches),
        )?);
        Ok(())
    }

    fn write_batch(&mut self, batch: &EventBatch) -> LadduDataResult<()> {
        RootWrite::send(&mut self.writing, batch)
    }

    fn finish(&mut self) -> LadduDataResult<()> {
        RootWrite::finish(&mut self.writing, &self.path)
    }

    fn abort(&mut self) -> LadduDataResult<()> {
        RootWrite::abort(&mut self.writing)
    }
}

impl Drop for AmpToolsSink {
    fn drop(&mut self) {
        let _ = self.abort();
    }
}

#[allow(clippy::cast_possible_truncation)]
fn float(value: f64, field: &str) -> LadduDataResult<f32> {
    let number = value as f32;
    if !number.is_finite() {
        return Err(sink_error(format!(
            "{field} contains a nonfinite value or a value outside Float_t range"
        )));
    }
    Ok(number)
}

fn transverse(fraction: f64, angle: f64) -> LadduDataResult<[f32; 2]> {
    if !(0.0..=1.0).contains(&fraction) {
        return Err(sink_error(
            "polarization_fraction must be finite and between 0 and 1",
        ));
    }
    if !angle.is_finite() {
        return Err(sink_error("polarization_angle must be finite"));
    }
    let (sin, cos) = angle.sin_cos();
    let mut components = [
        float(fraction * cos, "Px_Beam")?,
        float(fraction * sin, "Py_Beam")?,
    ];
    // Rounding a fully polarized vector must not take it outside the unit disk.
    if f64::from(components[0]).hypot(components[1].into()) > 1.0 {
        for x in &mut components {
            if *x != 0.0 {
                *x = f32::from_bits(x.to_bits() - 1);
            }
        }
    }
    Ok(components)
}

fn write_tree(
    path: &Path,
    name: &str,
    beam: usize,
    particles: &[usize],
    polarization: Option<(usize, usize)>,
    batches: Receiver<EventBatch>,
) -> LadduDataResult<()> {
    let mut file = root_writer(path, froot::WriteCompression::Zlib { level: 1 })?;
    let mut branches = AMP_BEAM
        .map(|key| (key, Target::Scalar(PrimitiveType::F32)))
        .to_vec();
    branches.push(("Weight", Target::Scalar(PrimitiveType::F32)));
    let counter = branches.len();
    branches.push(("NumFinalState", Target::Scalar(PrimitiveType::I32)));
    branches.extend(AMP_FINAL_STATE.map(|key| {
        (
            key,
            Target::Counted {
                counter,
                primitive: PrimitiveType::F32,
                inner_dimensions: &[],
            },
        )
    }));
    let mut tree = file
        .create_tree_from_branches(name, &branches)
        .map_err(|e| sink_error(format!("tree {name:?}: {e}")))?;
    let count = i32::try_from(particles.len()).map_err(sink_error)?;
    for batch in batches {
        let n = batch.len();
        let mut scalars = [(); 5].map(|()| Vec::with_capacity(n));
        let mut arrays = [(); 4].map(|()| Vec::with_capacity(n * particles.len()));
        for row in 0..n {
            let mut components = batch.p4_at(beam, row).components();
            if let Some((fraction, angle)) = polarization {
                let [px, py] =
                    transverse(batch.scalar_at(fraction, row), batch.scalar_at(angle, row))?;
                components[1] = px.into();
                components[2] = py.into();
            }
            for (i, v) in components.into_iter().enumerate() {
                scalars[i].push(float(v, AMP_BEAM[i])?);
            }
            scalars[4].push(float(batch.weights_at(row), "Weight")?);
            for &particle in particles {
                for (i, v) in batch
                    .p4_at(particle, row)
                    .components()
                    .into_iter()
                    .enumerate()
                {
                    arrays[i].push(float(v, AMP_FINAL_STATE[i])?);
                }
            }
        }
        let counts = vec![count; n];
        let offsets = (0..=n).map(|i| i * particles.len()).collect::<Vec<_>>();
        let mut values = scalars
            .iter()
            .map(|column| Values::Scalar(PrimitiveSlice::F32(column)))
            .collect::<Vec<_>>();
        values.push(Values::Scalar(PrimitiveSlice::I32(&counts)));
        values.extend(arrays.iter().map(|array| {
            Values::Counted(CountedValues {
                offsets: &offsets,
                inner_dimensions: &[],
                values: PrimitiveSlice::F32(array),
            })
        }));
        tree.append_branch_columns(&values).map_err(sink_error)?;
    }
    file.finish().map_err(sink_error)?;
    Ok(())
}
