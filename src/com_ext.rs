//! Domain-object helpers for the core [`QSConnection`].

use anyhow::Context;
use bstr::ByteSlice;

use crate::com::{CommandError, FilterDataFilename, QSConnection};
use crate::data::{FilterDataCollection, PlateData};
use crate::parser::{Command, ErrorResponse};
use crate::plate_setup::PlateSetup;
use crate::protocol::Protocol;

/// Domain-object helpers for a core SCPI connection.
#[allow(async_fn_in_trait)]
pub trait QSConnectionExt {
    /// Fetch and parse the plate setup for a run (or the current run).
    async fn get_plate_setup(
        &self,
        run: Option<String>,
    ) -> Result<PlateSetup, CommandError<ErrorResponse>>;

    /// Fetch the currently running protocol and parse it into a [`Protocol`].
    async fn get_running_protocol(&self) -> Result<Protocol, CommandError<ErrorResponse>>;

    /// Fetch and parse a single filter-data file into a [`PlateData`].
    async fn get_filterdata_one(
        &self,
        fref: FilterDataFilename,
        run: Option<String>,
    ) -> Result<PlateData, CommandError<ErrorResponse>>;
}

impl QSConnectionExt for QSConnection {
    async fn get_plate_setup(
        &self,
        run: Option<String>,
    ) -> Result<PlateSetup, CommandError<ErrorResponse>> {
        let path = match run {
            Some(run) => format!("{run}/apldbio/sds/plate_setup.xml"),
            None => "${LogFolder}/plate_setup.xml".to_string(),
        };
        let x = self.get_exp_file(&path).await?;
        let plate_setup: PlateSetup = quick_xml::de::from_str(&x.to_str_lossy())
            .with_context(|| "PlateSetup deserialization error")
            .map_err(CommandError::InternalError)?;

        Ok(plate_setup)
    }

    async fn get_running_protocol(&self) -> Result<Protocol, CommandError<ErrorResponse>> {
        let prot_command = self.get_running_protocol_string().await?;

        let cmd = Command::try_from(prot_command.clone()).map_err(|e| {
            CommandError::InternalError(anyhow::anyhow!("failed to parse protocol command: {e}"))
        })?;

        Protocol::from_scpicommand(&cmd).map_err(|e| {
            CommandError::InternalError(anyhow::anyhow!("failed to parse protocol: {e}"))
        })
    }

    async fn get_filterdata_one(
        &self,
        fref: FilterDataFilename,
        run: Option<String>,
    ) -> Result<PlateData, CommandError<ErrorResponse>> {
        let path = match run {
            Some(run) => format!("{run}/apldbio/sds/filter/{fref}"),
            None => format!("${{FilterFolder}}/{fref}"),
        };
        let x = self.get_exp_file(&path).await?;

        let filter_data_collection: FilterDataCollection =
            quick_xml::de::from_str(&x.to_str_lossy())
                .with_context(|| "PlatePointData deserialization error")
                .map_err(CommandError::InternalError)?;

        let plate_point_data = filter_data_collection
            .plate_point_data
            .into_iter()
            .next()
            .ok_or_else(|| {
                CommandError::InternalError(anyhow::anyhow!("No PlatePointData found"))
            })?;
        let plate_data = plate_point_data
            .plate_data
            .into_iter()
            .next()
            .ok_or_else(|| CommandError::InternalError(anyhow::anyhow!("No PlateData found")))?;
        Ok(plate_data)
    }
}
