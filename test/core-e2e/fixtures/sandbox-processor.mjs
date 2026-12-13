export default async function sandboxProcessor(job) {
  await job.progress(50);
  await job.log('sandbox processor completed');
  return { doubled: job.data.value * 2 };
}
