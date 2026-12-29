try {
  rs.status();
} catch (error) {
  if (error.code !== 94) throw error;
  const result = rs.initiate({_id: "a2", members: [{_id: 0, host: "mongo:27017"}]});
  if (!result.ok) throw new Error(JSON.stringify(result));
}
for (let attempt = 0; attempt < 60; ++attempt) {
  if (db.hello().isWritablePrimary) quit(0);
  sleep(1000);
}
throw new Error("MongoDB replica set did not elect a primary");
