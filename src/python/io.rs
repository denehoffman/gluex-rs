#[pyo3::pymodule(submodule)]
pub(crate) mod io {
    use super::super::flat_root;

    #[pymodule_export]
    use super::super::analysis_tree::{
        AnalysisTreeCuts, AnalysisTreeInspection, AnalysisTreeKinematics, AnalysisTreeP4,
        AnalysisTreeParticle, AnalysisTreeScalar, AnalysisTreeSchema, AnalysisTreeStandardField,
        AnalysisTreeX4, inspect_tree, read_analysis_tree,
    };

    #[pymodule_export]
    use super::super::thrown_tree::{ThrownTreeP4, ThrownTreeSchema, read_thrown_tree};

    #[pymodule_export]
    use super::super::mc_link::{MCMatch, read_linked_mc};

    use std::{
        collections::HashSet,
        path::PathBuf,
        sync::{Arc, Mutex},
    };

    use crate::{
        generation::{GlueXHddmConfig, HddmSink},
        io::{
            AmpToolsSource, FinalStateSpec, FsRootLayout, FsRootSource, PawianOrder, PawianSink,
            PawianSource, PawianUnit,
        },
    };
    use laddu::data::{
        RealVec4,
        data::EventBatch,
        io::{EventBatchIter, EventSink, EventSource, ReadPlan, WritePlan},
        schema::Schema,
    };
    use numpy::{IntoPyArray, PyArray1, PyReadonlyArray1, PyReadonlyArray2, ndarray::Array2};
    use pyo3::{
        exceptions::{PyRuntimeError, PyValueError},
        inspect::PyStaticExpr,
        prelude::*,
        types::PyDict,
    };

    pub(crate) struct DatasetResult(pub(crate) Py<PyAny>);
    pub(crate) struct WriteResult(Py<PyAny>);
    struct FormatSinkResult(Py<PyAny>);
    pub(crate) struct FormatSpecResult(Py<PyAny>);
    pub(crate) struct DatasetInput(pub(crate) Py<PyAny>);
    pub(crate) struct ExecutionInput(pub(crate) Py<PyAny>);

    impl<'a, 'py> FromPyObject<'a, 'py> for DatasetInput {
        type Error = PyErr;
        const INPUT_TYPE: PyStaticExpr = pyo3::type_hint_identifier!("laddu", "Dataset");

        fn extract(value: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
            Ok(Self(value.to_owned().unbind()))
        }
    }

    impl<'a, 'py> FromPyObject<'a, 'py> for ExecutionInput {
        type Error = PyErr;
        const INPUT_TYPE: PyStaticExpr = pyo3::type_hint_identifier!("laddu", "Execution");

        fn extract(value: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
            Ok(Self(value.to_owned().unbind()))
        }
    }

    impl<'py> IntoPyObject<'py> for DatasetResult {
        type Target = PyAny;
        type Output = Bound<'py, PyAny>;
        type Error = PyErr;
        const OUTPUT_TYPE: PyStaticExpr = pyo3::type_hint_identifier!("laddu", "Dataset");

        fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
            Ok(self.0.into_bound(py))
        }
    }

    impl<'py> IntoPyObject<'py> for WriteResult {
        type Target = PyAny;
        type Output = Bound<'py, PyAny>;
        type Error = PyErr;
        const OUTPUT_TYPE: PyStaticExpr = pyo3::type_hint_identifier!("laddu.io", "WriteResult");

        fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
            Ok(self.0.into_bound(py))
        }
    }

    impl<'py> IntoPyObject<'py> for FormatSinkResult {
        type Target = PyAny;
        type Output = Bound<'py, PyAny>;
        type Error = PyErr;
        const OUTPUT_TYPE: PyStaticExpr = pyo3::type_hint_identifier!("laddu.io", "FormatSink");

        fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
            Ok(self.0.into_bound(py))
        }
    }

    impl<'py> IntoPyObject<'py> for FormatSpecResult {
        type Target = PyAny;
        type Output = Bound<'py, PyAny>;
        type Error = PyErr;
        const OUTPUT_TYPE: PyStaticExpr = pyo3::type_hint_identifier!("laddu.io", "FormatSpec");

        fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
            Ok(self.0.into_bound(py))
        }
    }

    fn io_error(error: impl std::fmt::Display) -> PyErr {
        PyRuntimeError::new_err(error.to_string())
    }

    fn pawian_final_state(
        particles: Option<usize>,
        names: Option<Vec<String>>,
    ) -> PyResult<FinalStateSpec> {
        if let Some(names) = names {
            if particles.is_some_and(|particles| particles != names.len()) {
                return Err(PyValueError::new_err(
                    "particles must match the length of final_state_names",
                ));
            }
            return checked_names(names).map(FinalStateSpec::Names);
        }
        match particles {
            Some(0) => Err(PyValueError::new_err("particles must be positive")),
            Some(count) => Ok(FinalStateSpec::Count(count)),
            None => Err(PyValueError::new_err(
                "supply particles or final_state_names",
            )),
        }
    }

    fn checked_names(names: Vec<String>) -> PyResult<Vec<String>> {
        if names.is_empty()
            || names
                .iter()
                .any(|name| name.trim().is_empty() || name == "beam" || name == "target")
            || names.iter().collect::<HashSet<_>>().len() != names.len()
        {
            return Err(PyValueError::new_err(
                "final_state_names must contain one or more distinct nonempty names, excluding beam and target",
            ));
        }
        Ok(names)
    }

    #[derive(Clone, Copy)]
    struct PawianOptions {
        weights: Option<bool>,
        polarization: bool,
        order: PawianOrder,
        unit: PawianUnit,
    }

    impl PawianOptions {
        fn new(
            weights: Option<bool>,
            polarization: bool,
            order: &str,
            unit: &str,
        ) -> PyResult<Self> {
            let order = match order {
                "px_py_pz_e" => PawianOrder::PxPyPzE,
                "e_px_py_pz" => PawianOrder::EPxPyPz,
                _ => {
                    return Err(PyValueError::new_err(
                        "order must be 'px_py_pz_e' or 'e_px_py_pz'",
                    ));
                }
            };
            let unit = match unit {
                "GeV" => PawianUnit::GeV,
                "MeV" => PawianUnit::MeV,
                _ => return Err(PyValueError::new_err("unit must be 'GeV' or 'MeV'")),
            };
            Ok(Self {
                weights,
                polarization,
                order,
                unit,
            })
        }
    }

    #[derive(Clone)]
    enum Source {
        AmpTools(AmpToolsSource),
        FsRoot(FsRootSource),
        Pawian(PawianSource),
    }

    #[derive(Clone)]
    enum SourceConfig {
        AmpTools {
            names: Option<Vec<String>>,
            weight_branch: Option<String>,
            tree: String,
            pol_in_beam: bool,
        },
        FsRoot(FsRootLayout),
        Pawian {
            final_state: FinalStateSpec,
            options: PawianOptions,
        },
    }

    impl SourceConfig {
        fn uproot_reader<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
            match self {
                Self::AmpTools {
                    names,
                    tree,
                    pol_in_beam,
                    weight_branch,
                } => flat_root::amptools_reader(
                    py,
                    names.as_deref(),
                    tree,
                    *pol_in_beam,
                    weight_branch.as_deref(),
                ),
                Self::FsRoot(layout) => flat_root::fsroot_reader(py, layout),
                Self::Pawian { .. } => Ok(None),
            }
        }

        fn open(&self, path: PathBuf) -> Source {
            match self {
                Self::AmpTools {
                    names,
                    tree,
                    pol_in_beam,
                    weight_branch,
                } => {
                    let mut source = AmpToolsSource::new(path)
                        .with_tree(tree)
                        .with_pol_in_beam(*pol_in_beam);
                    if let Some(names) = names {
                        source = source.with_final_state_names(names.clone());
                    }
                    if let Some(branch) = weight_branch {
                        source = source.with_weight_branch(branch);
                    }
                    Source::AmpTools(source)
                }
                Self::FsRoot(layout) => Source::FsRoot(layout.clone().source(path)),
                Self::Pawian {
                    final_state,
                    options,
                } => Source::Pawian(
                    PawianSource::new(path, final_state.clone())
                        .with_weights(options.weights.unwrap_or(false))
                        .with_polarization(options.polarization)
                        .with_order(options.order)
                        .with_unit(options.unit),
                ),
            }
        }
    }

    impl Source {
        fn inner(&self) -> &dyn EventSource {
            match self {
                Self::AmpTools(value) => value,
                Self::FsRoot(value) => value,
                Self::Pawian(value) => value,
            }
        }
    }

    #[derive(Clone)]
    enum Sink {
        AmpTools {
            names: Option<Vec<String>>,
            tree: String,
            pol_in_beam: bool,
        },
        FsRoot(FsRootLayout),
        Pawian {
            final_state: Option<FinalStateSpec>,
            options: PawianOptions,
        },
        Hddm(GlueXHddmConfig),
    }

    impl Sink {
        fn write_batches(
            &self,
            path: PathBuf,
            batches: &Bound<'_, PyAny>,
            schema: &Bound<'_, PyAny>,
        ) -> PyResult<()> {
            let mut sink: Box<dyn EventSink> = match self {
                Self::AmpTools {
                    names,
                    tree,
                    pol_in_beam,
                } => {
                    return flat_root::write_amptools(
                        &path,
                        batches,
                        schema,
                        names.as_deref(),
                        tree,
                        *pol_in_beam,
                    );
                }
                Self::FsRoot(layout) => Box::new(layout.clone().sink(path)),
                Self::Pawian {
                    final_state,
                    options,
                } => {
                    let mut sink = PawianSink::new(path)
                        .with_polarization(options.polarization)
                        .with_order(options.order)
                        .with_unit(options.unit);
                    if let Some(state) = final_state {
                        sink = sink.with_final_state(state.clone());
                    }
                    if let Some(weights) = options.weights {
                        sink = sink.with_weights(weights);
                    }
                    Box::new(sink)
                }
                Self::Hddm(config) => {
                    Box::new(HddmSink::new(path, config.clone()).map_err(io_error)?)
                }
            };
            let schema = Arc::new(
                Schema::new(
                    schema.getattr("p4s")?.extract::<Vec<String>>()?,
                    schema.getattr("scalars")?.extract::<Vec<String>>()?,
                    true,
                )
                .map_err(io_error)?,
            );
            let result = (|| {
                sink.begin(Arc::clone(&schema), WritePlan::default())
                    .map_err(io_error)?;
                for item in batches.try_iter()? {
                    let batch = rust_batch(&item?, Arc::clone(&schema))?;
                    sink.write_batch(&batch).map_err(io_error)?;
                }
                sink.finish().map_err(io_error)
            })();
            if result.is_err() {
                let _ = sink.abort();
            }
            result
        }
    }

    /// Callbacks passed to laddu.io.FormatSpec. laddu handles partitioning and output paths.
    #[pyclass]
    struct Adapter {
        source: Option<SourceConfig>,
        sink: Option<Sink>,
    }

    #[pymethods]
    impl Adapter {
        #[pyo3(signature = (source, *, options))]
        fn describe(
            &self,
            py: Python<'_>,
            source: &Bound<'_, PyAny>,
            options: &Bound<'_, PyAny>,
        ) -> PyResult<Py<PyAny>> {
            let _ = options;
            let source = self
                .source
                .as_ref()
                .expect("reader callback has a source")
                .open(source.extract()?);
            let schema = source.inner().schema().map_err(io_error)?;
            let length = source.inner().num_events().map_err(io_error)?;
            let laddu_io = py.import("laddu.io")?;
            let kwargs = PyDict::new(py);
            kwargs.set_item(
                "p4s",
                schema
                    .p4s()
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>(),
            )?;
            kwargs.set_item(
                "scalars",
                schema
                    .scalars()
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>(),
            )?;
            kwargs.set_item("weights", schema.has_weight())?;
            let schema = laddu_io.getattr("Schema")?.call((), Some(&kwargs))?;
            let kwargs = PyDict::new(py);
            kwargs.set_item("length", length)?;
            Ok(laddu_io
                .getattr("SourceInfo")?
                .call((schema,), Some(&kwargs))?
                .unbind())
        }

        #[pyo3(signature = (source, *, options, plan))]
        fn read_batches(
            &self,
            source: &Bound<'_, PyAny>,
            options: &Bound<'_, PyAny>,
            plan: &Bound<'_, PyAny>,
        ) -> PyResult<Py<PyAny>> {
            let _ = options;
            let path: PathBuf = source.extract()?;
            let source = self.source.as_ref().expect("reader callback has a source");
            let mut read_plan = ReadPlan::serial();
            read_plan.chunk_size = plan.getattr("chunk_size")?.extract()?;
            let source = source.open(path);
            Ok(Py::new(
                plan.py(),
                ReadBatches {
                    batches: Mutex::new(source.inner().batches(read_plan).map_err(io_error)?),
                },
            )?
            .into_any())
        }

        #[pyo3(signature = (target, batches, *, options, schema, plan))]
        fn write_batches(
            &self,
            target: PathBuf,
            batches: &Bound<'_, PyAny>,
            options: &Bound<'_, PyAny>,
            schema: &Bound<'_, PyAny>,
            plan: &Bound<'_, PyAny>,
        ) -> PyResult<()> {
            let _ = (options, plan);
            self.sink
                .as_ref()
                .expect("writer callback has a sink")
                .write_batches(target, batches, schema)
        }
    }

    #[pyclass]
    struct ReadBatches {
        batches: Mutex<EventBatchIter>,
    }

    #[pymethods]
    impl ReadBatches {
        fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
            slf
        }

        fn __next__(&mut self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
            let next = self.batches.lock().map_err(io_error)?.next();
            next.map(|result| python_batch(py, &result.map_err(io_error)?))
                .transpose()
        }
    }

    fn python_batch(py: Python<'_>, batch: &EventBatch) -> PyResult<Py<PyAny>> {
        let schema = batch.schema();
        let p4s = PyDict::new(py);
        for (index, name) in schema.p4s().iter().enumerate() {
            let values = batch
                .vec4_column(index)
                .iter()
                .flat_map(|p4| p4.components())
                .collect();
            let array = Array2::from_shape_vec((batch.len(), 4), values).map_err(io_error)?;
            p4s.set_item(name.as_ref(), array.into_pyarray(py))?;
        }
        let scalars = PyDict::new(py);
        for (index, name) in schema.scalars().iter().enumerate() {
            scalars.set_item(
                name.as_ref(),
                PyArray1::from_vec(py, batch.scalar_column(index).to_vec()),
            )?;
        }
        let kwargs = PyDict::new(py);
        kwargs.set_item("p4s", p4s)?;
        kwargs.set_item("scalars", scalars)?;
        kwargs.set_item("length", batch.len())?;
        if let Some(weights) = batch.weights_column() {
            kwargs.set_item("weights", PyArray1::from_vec(py, weights.to_vec()))?;
        }
        Ok(py
            .import("laddu.io")?
            .getattr("EventBatch")?
            .call((), Some(&kwargs))?
            .unbind())
    }

    fn rust_batch(batch: &Bound<'_, PyAny>, schema: Arc<Schema>) -> PyResult<EventBatch> {
        let length = batch.len()?;
        let p4s = batch.getattr("p4s")?;
        let mut p4_columns = Vec::with_capacity(schema.n_p4s());
        for name in schema.p4s() {
            let array = p4s
                .get_item(name.as_ref())?
                .extract::<PyReadonlyArray2<'_, f64>>()?;
            let values = array.as_array();
            if values.nrows() != length || values.ncols() != 4 {
                return Err(PyValueError::new_err(format!(
                    "four-vector {name} must have shape ({length}, 4)"
                )));
            }
            p4_columns.push(
                values
                    .outer_iter()
                    .map(|row| RealVec4::new(row[0], row[1], row[2], row[3]))
                    .collect(),
            );
        }
        let scalars = batch.getattr("scalars")?;
        let mut scalar_columns = Vec::with_capacity(schema.n_scalars());
        for name in schema.scalars() {
            let array = scalars
                .get_item(name.as_ref())?
                .extract::<PyReadonlyArray1<'_, f64>>()?;
            scalar_columns.push(Arc::<[f64]>::from(
                array.as_array().iter().copied().collect::<Vec<_>>(),
            ));
        }
        let array = batch
            .getattr("weights")?
            .extract::<PyReadonlyArray1<'_, f64>>()?;
        let weights = Arc::<[f64]>::from(array.as_array().iter().copied().collect::<Vec<_>>());
        EventBatch::new_with_len(schema, p4_columns, scalar_columns, Some(weights), length)
            .map_err(io_error)
    }

    fn format_spec(
        py: Python<'_>,
        name: &str,
        extension: &str,
        adapter: &Bound<'_, Adapter>,
    ) -> PyResult<Py<PyAny>> {
        let kwargs = PyDict::new(py);
        kwargs.set_item("name", name)?;
        kwargs.set_item("extension", extension)?;
        if let Some(source) = &adapter.borrow().source {
            // Inspect and stream with the same backend, including for reusable formats.
            let reader = source
                .uproot_reader(py)?
                .unwrap_or_else(|| adapter.clone().into_any());
            kwargs.set_item("describe", reader.getattr("describe")?)?;
            kwargs.set_item("read_batches", reader.getattr("read_batches")?)?;
        }
        if adapter.borrow().sink.is_some() {
            kwargs.set_item("write_batches", adapter.getattr("write_batches")?)?;
        }
        Ok(py
            .import("laddu.io")?
            .getattr("FormatSpec")?
            .call((), Some(&kwargs))?
            .unbind())
    }

    fn build_format(
        py: Python<'_>,
        name: &str,
        extension: &str,
        source: Option<SourceConfig>,
        sink: Option<Sink>,
    ) -> PyResult<Py<PyAny>> {
        let adapter = Py::new(py, Adapter { source, sink })?;
        format_spec(py, name, extension, adapter.bind(py))
    }

    fn read_dataset(
        py: Python<'_>,
        path: PathBuf,
        source: SourceConfig,
        name: &str,
        extension: &str,
        cache: &str,
        execution: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let spec = build_format(py, name, extension, Some(source), None)?;
        let kwargs = PyDict::new(py);
        kwargs.set_item("cache", cache)?;
        if let Some(execution) = execution {
            kwargs.set_item("execution", execution)?;
        }
        Ok(spec
            .bind(py)
            .call_method("read", (path,), Some(&kwargs))?
            .unbind())
    }

    #[allow(clippy::too_many_arguments)]
    fn format_sink(
        py: Python<'_>,
        path: PathBuf,
        sink: Sink,
        name: &str,
        extension: &str,
        output: &str,
        chunk_size: Option<usize>,
        execution: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let spec = build_format(py, name, extension, None, Some(sink))?;
        let kwargs = PyDict::new(py);
        kwargs.set_item("output", output)?;
        kwargs.set_item("chunk_size", chunk_size)?;
        if let Some(execution) = execution {
            kwargs.set_item("execution", execution)?;
        }
        Ok(spec
            .bind(py)
            .call_method("sink", (path,), Some(&kwargs))?
            .unbind())
    }

    #[allow(clippy::too_many_arguments)]
    fn write_dataset(
        py: Python<'_>,
        dataset: &Bound<'_, PyAny>,
        path: PathBuf,
        sink: Sink,
        name: &str,
        extension: &str,
        output: &str,
        chunk_size: Option<usize>,
        execution: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let sink = format_sink(
            py, path, sink, name, extension, output, chunk_size, execution,
        )?;
        Ok(dataset.call_method1("write_to", (sink.bind(py),))?.unbind())
    }

    pub(crate) fn write_hddm(
        py: Python<'_>,
        dataset: &Bound<'_, PyAny>,
        path: PathBuf,
        config: GlueXHddmConfig,
        output: &str,
        chunk_size: Option<usize>,
        execution: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<WriteResult> {
        write_dataset(
            py,
            dataset,
            path,
            Sink::Hddm(config),
            "gluex-hddm",
            "hddm",
            output,
            chunk_size,
            execution,
        )
        .map(WriteResult)
    }

    fn fsroot_layout(
        final_state_names: Option<Vec<String>>,
        tree: &str,
        prefix: &str,
        weight_branch: Option<String>,
    ) -> PyResult<FsRootLayout> {
        let layout = FsRootLayout {
            final_state_names: final_state_names.map(checked_names).transpose()?,
            tree: tree.into(),
            prefix: prefix.into(),
            weight_branch,
        };
        layout.weight_name().map_err(PyValueError::new_err)?;
        Ok(layout)
    }

    fn pawian_config(
        final_state_names: Option<Vec<String>>,
        weights: Option<bool>,
        polarization: bool,
        order: &str,
        unit: &str,
    ) -> PyResult<Sink> {
        Ok(Sink::Pawian {
            final_state: final_state_names
                .map(checked_names)
                .transpose()?
                .map(FinalStateSpec::Names),
            options: PawianOptions::new(weights, polarization, order, unit)?,
        })
    }

    /// AmpTools reader and writer specification for laddu datasets.
    ///
    /// Install `gluex-rs[root-io]` to read ROOT 6.40 files with uproot.
    /// Infer the final state per file or supply ordered final_state_names.
    /// input_weight_branch selects a required Float_t branch on read only.
    /// Writing always uses Weight and requires the optional `root-io` extra.
    #[pyfunction]
    #[pyo3(signature = (*, final_state_names=None, tree="kin", pol_in_beam=false, input_weight_branch=None))]
    pub(crate) fn amptools_format(
        py: Python<'_>,
        final_state_names: Option<Vec<String>>,
        tree: &str,
        pol_in_beam: bool,
        input_weight_branch: Option<String>,
    ) -> PyResult<FormatSpecResult> {
        let names = final_state_names.map(checked_names).transpose()?;
        let source = SourceConfig::AmpTools {
            names: names.clone(),
            tree: tree.into(),
            pol_in_beam,
            weight_branch: input_weight_branch,
        };
        let sink = Sink::AmpTools {
            names,
            tree: tree.into(),
            pol_in_beam,
        };
        build_format(py, "amptools", "root", Some(source), Some(sink)).map(FormatSpecResult)
    }

    /// FSRoot reader and writer specification for laddu datasets.
    ///
    /// Install `gluex-rs[root-io]` to read ROOT 6.40 files with uproot.
    /// Infer P1, P2, ... for each input or give final_state_names in slot order.
    /// If supplied, weight_branch must exist on input and names the output branch.
    /// The default reads weight if present and always writes weight.
    #[pyfunction]
    #[pyo3(signature = (*, final_state_names=None, tree="nt", prefix="", weight_branch=None))]
    fn fsroot_format(
        py: Python<'_>,
        final_state_names: Option<Vec<String>>,
        tree: &str,
        prefix: &str,
        weight_branch: Option<String>,
    ) -> PyResult<FormatSpecResult> {
        let layout = fsroot_layout(final_state_names, tree, prefix, weight_branch)?;
        build_format(
            py,
            "fsroot",
            "root",
            Some(SourceConfig::FsRoot(layout.clone())),
            Some(Sink::FsRoot(layout)),
        )
        .map(FormatSpecResult)
    }

    /// Reusable PAWIAN text layout for laddu datasets.
    ///
    /// Supply particles or final_state_names. A count checks the inferred
    /// output width. Names select and order the output columns. By default
    /// read unweighted events and reject loss of non-unit weights on write.
    /// Set weights=True to include weights or False to discard them.
    #[pyfunction]
    #[pyo3(signature = (*, particles=None, final_state_names=None, weights=None, polarization=false, order="px_py_pz_e", unit="GeV"))]
    fn pawian_format(
        py: Python<'_>,
        particles: Option<usize>,
        final_state_names: Option<Vec<String>>,
        weights: Option<bool>,
        polarization: bool,
        order: &str,
        unit: &str,
    ) -> PyResult<FormatSpecResult> {
        let final_state = pawian_final_state(particles, final_state_names)?;
        let options = PawianOptions::new(weights, polarization, order, unit)?;
        build_format(
            py,
            "pawian",
            "dat",
            Some(SourceConfig::Pawian {
                final_state: final_state.clone(),
                options,
            }),
            Some(Sink::Pawian {
                final_state: Some(final_state),
                options,
            }),
        )
        .map(FormatSpecResult)
    }

    /// Configure an FSRoot sink for laddu.Dataset.write_to.
    ///
    /// Infer numbered final-state slots or supply final_state_names in output
    /// order. The prefix applies to four-vectors only. Weights default to weight.
    #[pyfunction]
    #[pyo3(signature = (path, *, final_state_names=None, tree="nt", prefix="", weight_branch=None, output="auto", chunk_size=None, execution=None))]
    fn fsroot_sink(
        py: Python<'_>,
        path: PathBuf,
        final_state_names: Option<Vec<String>>,
        tree: &str,
        prefix: &str,
        weight_branch: Option<String>,
        output: &str,
        chunk_size: Option<usize>,
        execution: Option<ExecutionInput>,
    ) -> PyResult<FormatSinkResult> {
        format_sink(
            py,
            path,
            Sink::FsRoot(fsroot_layout(
                final_state_names,
                tree,
                prefix,
                weight_branch,
            )?),
            "fsroot",
            "root",
            output,
            chunk_size,
            execution.as_ref().map(|value| value.0.bind(py)),
        )
        .map(FormatSinkResult)
    }

    /// Configure a PAWIAN sink for laddu.Dataset.write_to.
    ///
    /// Infer numbered slots or a single particle, or choose final_state_names
    /// in output order. Set weights=True to include weights or False to discard
    /// them. The default rejects non-unit weights.
    #[pyfunction]
    #[pyo3(signature = (path, *, final_state_names=None, weights=None, polarization=false, order="px_py_pz_e", unit="GeV", output="auto", chunk_size=None, execution=None))]
    fn pawian_sink(
        py: Python<'_>,
        path: PathBuf,
        final_state_names: Option<Vec<String>>,
        weights: Option<bool>,
        polarization: bool,
        order: &str,
        unit: &str,
        output: &str,
        chunk_size: Option<usize>,
        execution: Option<ExecutionInput>,
    ) -> PyResult<FormatSinkResult> {
        format_sink(
            py,
            path,
            pawian_config(final_state_names, weights, polarization, order, unit)?,
            "pawian",
            "dat",
            output,
            chunk_size,
            execution.as_ref().map(|value| value.0.bind(py)),
        )
        .map(FormatSinkResult)
    }

    /// Read an AmpTools kin tree into a laddu dataset.
    ///
    /// Infer final_1, final_2, ... from NumFinalState, or supply ordered
    /// final_state_names for custom labels or an empty tree. An explicit
    /// weight_branch must exist and be Float_t. By default read Weight if
    /// present and use unit weights otherwise.
    /// Install `gluex-rs[root-io]` to read ROOT 6.40 files with uproot.
    #[pyfunction]
    #[pyo3(signature = (path, *, final_state_names=None, tree="kin", pol_in_beam=false, weight_branch=None, cache="fastest", execution=None))]
    fn read_amptools(
        py: Python<'_>,
        path: PathBuf,
        final_state_names: Option<Vec<String>>,
        tree: &str,
        pol_in_beam: bool,
        weight_branch: Option<String>,
        cache: &str,
        execution: Option<ExecutionInput>,
    ) -> PyResult<DatasetResult> {
        let source = SourceConfig::AmpTools {
            names: final_state_names.map(checked_names).transpose()?,
            tree: tree.into(),
            pol_in_beam,
            weight_branch,
        };
        read_dataset(
            py,
            path,
            source,
            "amptools",
            "root",
            cache,
            execution.as_ref().map(|value| value.0.bind(py)),
        )
        .map(DatasetResult)
    }

    /// Read an FSRoot nt tree into a laddu dataset.
    ///
    /// Infer numbered particles from complete En, Px, Py and Pz branch sets
    /// or name them in order with final_state_names. Accept Float_t or Double_t
    /// per branch. Use weight if present, otherwise unit weights. An explicitly
    /// requested weight_branch must exist.
    /// Install `gluex-rs[root-io]` to read ROOT 6.40 files with uproot.
    #[pyfunction]
    #[pyo3(signature = (path, *, final_state_names=None, tree="nt", prefix="", weight_branch=None, cache="fastest", execution=None))]
    fn read_fsroot(
        py: Python<'_>,
        path: PathBuf,
        final_state_names: Option<Vec<String>>,
        tree: &str,
        prefix: &str,
        weight_branch: Option<String>,
        cache: &str,
        execution: Option<ExecutionInput>,
    ) -> PyResult<DatasetResult> {
        let source = SourceConfig::FsRoot(fsroot_layout(
            final_state_names,
            tree,
            prefix,
            weight_branch,
        )?);
        read_dataset(
            py,
            path,
            source,
            "fsroot",
            "root",
            cache,
            execution.as_ref().map(|value| value.0.bind(py)),
        )
        .map(DatasetResult)
    }

    /// Read PAWIAN text events into a laddu dataset.
    ///
    /// Supply particles or ordered final_state_names to define event boundaries.
    /// Reading assumes no weight field unless weights=True.
    #[pyfunction]
    #[pyo3(signature = (path, *, particles=None, final_state_names=None, weights=None, polarization=false, order="px_py_pz_e", unit="GeV", cache="fastest", execution=None))]
    fn read_pawian(
        py: Python<'_>,
        path: PathBuf,
        particles: Option<usize>,
        final_state_names: Option<Vec<String>>,
        weights: Option<bool>,
        polarization: bool,
        order: &str,
        unit: &str,
        cache: &str,
        execution: Option<ExecutionInput>,
    ) -> PyResult<DatasetResult> {
        let source = SourceConfig::Pawian {
            final_state: pawian_final_state(particles, final_state_names)?,
            options: PawianOptions::new(weights, polarization, order, unit)?,
        };
        read_dataset(
            py,
            path,
            source,
            "pawian",
            "dat",
            cache,
            execution.as_ref().map(|value| value.0.bind(py)),
        )
        .map(DatasetResult)
    }

    /// Write a laddu dataset to a native AmpTools TTree (requires the `root-io` extra).
    ///
    /// Write numbered final-state slots in index order. Use final_state_names
    /// to choose or order other four-vectors. Weights always go to Weight.
    /// By default the beam four-vector is preserved. Set `pol_in_beam=True` to
    /// store linear polarization from the dataset in the transverse beam branches.
    #[pyfunction]
    #[pyo3(signature = (dataset, path, *, final_state_names=None, tree="kin", pol_in_beam=false, output="auto", chunk_size=None, execution=None))]
    fn write_amptools(
        py: Python<'_>,
        dataset: DatasetInput,
        path: PathBuf,
        final_state_names: Option<Vec<String>>,
        tree: &str,
        pol_in_beam: bool,
        output: &str,
        chunk_size: Option<usize>,
        execution: Option<ExecutionInput>,
    ) -> PyResult<WriteResult> {
        let sink = Sink::AmpTools {
            names: final_state_names.map(checked_names).transpose()?,
            tree: tree.into(),
            pol_in_beam,
        };
        write_dataset(
            py,
            dataset.0.bind(py),
            path,
            sink,
            "amptools",
            "root",
            output,
            chunk_size,
            execution.as_ref().map(|value| value.0.bind(py)),
        )
        .map(WriteResult)
    }

    /// Write a laddu dataset to an FSRoot tree with Double_t branches.
    ///
    /// Infer consecutive final_1, final_2, ... columns or a single particle.
    /// Use final_state_names to select and order custom columns. The prefix
    /// applies to momentum branches only. Weights default to weight.
    #[pyfunction]
    #[pyo3(signature = (dataset, path, *, final_state_names=None, tree="nt", prefix="", weight_branch=None, output="auto", chunk_size=None, execution=None))]
    fn write_fsroot(
        py: Python<'_>,
        dataset: DatasetInput,
        path: PathBuf,
        final_state_names: Option<Vec<String>>,
        tree: &str,
        prefix: &str,
        weight_branch: Option<String>,
        output: &str,
        chunk_size: Option<usize>,
        execution: Option<ExecutionInput>,
    ) -> PyResult<WriteResult> {
        write_dataset(
            py,
            dataset.0.bind(py),
            path,
            Sink::FsRoot(fsroot_layout(
                final_state_names,
                tree,
                prefix,
                weight_branch,
            )?),
            "fsroot",
            "root",
            output,
            chunk_size,
            execution.as_ref().map(|value| value.0.bind(py)),
        )
        .map(WriteResult)
    }

    /// Write a laddu dataset in PAWIAN's text layout.
    ///
    /// Infer consecutive final_1, final_2, ... columns or a single particle.
    /// Use final_state_names to select and order other four-vectors. By default
    /// write unweighted events and reject non-unit weights. Set weights=True
    /// to write weights or False to discard them. Weights and exported
    /// four-vector components must be finite.
    #[pyfunction]
    #[pyo3(signature = (dataset, path, *, final_state_names=None, weights=None, polarization=false, order="px_py_pz_e", unit="GeV", output="auto", chunk_size=None, execution=None))]
    fn write_pawian(
        py: Python<'_>,
        dataset: DatasetInput,
        path: PathBuf,
        final_state_names: Option<Vec<String>>,
        weights: Option<bool>,
        polarization: bool,
        order: &str,
        unit: &str,
        output: &str,
        chunk_size: Option<usize>,
        execution: Option<ExecutionInput>,
    ) -> PyResult<WriteResult> {
        write_dataset(
            py,
            dataset.0.bind(py),
            path,
            pawian_config(final_state_names, weights, polarization, order, unit)?,
            "pawian",
            "dat",
            output,
            chunk_size,
            execution.as_ref().map(|value| value.0.bind(py)),
        )
        .map(WriteResult)
    }
}
