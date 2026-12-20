use std::time::Duration;

use anyhow::{Context, Result};
use futures_util::StreamExt;
use serde::Serialize;
use zbus::{Connection, OwnedObjectPath, proxy};

const SERVICE: &str = "org.freedesktop.GeoClue2";
const DESKTOP_ID: &str = "geoclue-browser-bridge";
const ACCURACY_LEVEL_EXACT: u32 = 8;
const TIMEOUT: Duration = Duration::from_secs(25);

#[proxy(
    interface = "org.freedesktop.GeoClue2.Manager",
    default_service = "org.freedesktop.GeoClue2",
    default_path = "/org/freedesktop/GeoClue2/Manager"
)]
trait Manager {
    fn get_client(&self) -> zbus::Result<OwnedObjectPath>;
}

#[proxy(
    interface = "org.freedesktop.GeoClue2.Client",
    default_service = "org.freedesktop.GeoClue2"
)]
trait Client {
    #[zbus(property)]
    fn set_desktop_id(&self, id: &str) -> zbus::Result<()>;

    #[zbus(property)]
    fn set_requested_accuracy_level(&self, level: u32) -> zbus::Result<()>;

    #[zbus(signal)]
    fn location_updated(&self, old: OwnedObjectPath, new: OwnedObjectPath) -> zbus::Result<()>;

    fn start(&self) -> zbus::Result<()>;
}

#[derive(Serialize, zbus::DeserializeDict, zbus::Type)]
#[zbus(signature = "a{sv}", rename_all = "PascalCase")]
pub(crate) struct Position {
    latitude: f64,
    longitude: f64,
    accuracy: f64,
}

impl Position {
    fn is_valid(&self) -> bool {
        (-90.0..=90.0).contains(&self.latitude)
            && (-180.0..=180.0).contains(&self.longitude)
            && self.accuracy.is_finite()
            && self.accuracy >= 0.0
    }
}

pub(crate) async fn locate() -> Result<Position> {
    tokio::time::timeout(TIMEOUT, first_position())
        .await
        .context("GeoClue did not return a valid location before the timeout")?
}

async fn first_position() -> Result<Position> {
    // GeoClue removes this one-shot client when its private bus connection closes.
    let connection = Connection::system()
        .await
        .context("Connect to the system D-Bus")?;
    let manager = ManagerProxy::new(&connection).await?;
    let path = manager
        .get_client()
        .await
        .context("Create a GeoClue client")?;
    let client = ClientProxy::builder(&connection).path(path).build().await?;
    client.set_desktop_id(DESKTOP_ID).await?;
    client
        .set_requested_accuracy_level(ACCURACY_LEVEL_EXACT)
        .await?;

    let mut updates = client.receive_location_updated().await?;
    client.start().await.context("Start the GeoClue client")?;
    while let Some(update) = updates.next().await {
        let path = update.args()?.new;
        if path.as_str() == "/" {
            continue;
        }
        let reply = match connection
            .call_method(
                Some(SERVICE),
                path,
                Some("org.freedesktop.DBus.Properties"),
                "GetAll",
                &"org.freedesktop.GeoClue2.Location",
            )
            .await
        {
            Ok(reply) => reply,
            // An update can be superseded before its location object is read.
            Err(zbus::Error::MethodError(name, _, _))
                if name.as_str() == "org.freedesktop.DBus.Error.UnknownObject" =>
            {
                continue;
            }
            Err(error) => return Err(error).context("Read the GeoClue location"),
        };
        let position: Position = reply.body().deserialize()?;
        if position.is_valid() {
            return Ok(position);
        }
    }

    anyhow::bail!("GeoClue stopped sending location updates")
}
