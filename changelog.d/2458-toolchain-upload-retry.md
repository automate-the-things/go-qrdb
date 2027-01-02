Changed:

- **CI: the upload of the toolchain image has a time limit and one second try (#2458).** The first upload may take 30 minutes. If it fails or reaches its limit, the job uploads the image once more within 20 minutes and replaces what the first upload left. A second failure fails the job. The integration image's upload works the same way.
