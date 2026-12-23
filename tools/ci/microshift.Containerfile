# Pins for the VM lanes, never built: the builder of the VM disk and the
# MicroShift image the disk is made from. Dependabot bumps them, and the
# bump PR runs the VM lanes on the new disk.
FROM quay.io/centos-bootc/bootc-image-builder:latest@sha256:eb97e05e9040c3d51feeaafa2588f163b176ce46fdba0b186ee3fc50f6272b76 AS bib
FROM ghcr.io/epheo/microshift:latest@sha256:ad9daad065def9af0dd27286723027f0fa247d415e3efe6859ec143588804a1a
