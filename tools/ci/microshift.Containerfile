# Pins for the VM lanes, never built: the builder of the VM disk and the
# MicroShift image the disk is made from. Dependabot bumps them, and the
# bump PR runs the VM lanes on the new disk.
FROM quay.io/centos-bootc/bootc-image-builder:latest@sha256:a829b782ecee4764edcac472d5672a76f20002143618fcfbd17dc1cc7319e642 AS bib
FROM ghcr.io/epheo/microshift:latest@sha256:5a680172b1395d2f460ff27d744e53d378d28322e5fa08d7a17f6d3e6554d1fd
