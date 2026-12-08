print('eventos: ' + db.event_log.countDocuments());
print('--- por tipo ---');
db.event_log.aggregate([
  { $group: { _id: '$eventType', n: { $sum: 1 } } },
  { $sort: { n: -1 } },
]).forEach(function (d) { print('  ' + d._id + ': ' + d.n); });
print('--- duplicados eventId (debe ser 0) ---');
print('  ' + db.event_log.aggregate([
  { $group: { _id: '$eventId', n: { $sum: 1 } } },
  { $match: { n: { $gt: 1 } } },
]).toArray().length);
