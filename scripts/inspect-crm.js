print('total eventos: ' + db.event_log.countDocuments());

print('--- por tipo ---');
db.event_log.aggregate([
  { $group: { _id: '$eventType', n: { $sum: 1 } } },
  { $sort: { n: -1 } },
]).forEach(function (d) { print('  ' + d._id + ': ' + d.n); });

print('--- por topic ---');
db.event_log.aggregate([
  { $group: { _id: '$topic', n: { $sum: 1 } } },
]).forEach(function (d) { print('  ' + d._id + ': ' + d.n); });

print('--- eventId duplicados (debe ser 0) ---');
print('  ' + db.event_log.aggregate([
  { $group: { _id: '$eventId', n: { $sum: 1 } } },
  { $match: { n: { $gt: 1 } } },
]).toArray().length);

print('--- eventos de la activacion activa (72245005) ---');
db.event_log.find(
  { correlationId: '72245005-a46f-4d3d-822c-04cb764d4645' },
  { eventType: 1, topic: 1, source: 1, version: 1, _id: 0 },
).forEach(function (d) {
  print('  ' + d.eventType + ' | ' + d.topic + ' | ' + d.source + ' | v' + d.version);
});
