// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.uploader

import com.microsoft.azure.kusto.ingest.v2.common.utils.SasRedactor
import com.microsoft.azure.kusto.ingest.v2.models.ContainerInfo

data class ExtendedContainerInfo(
    val containerInfo: ContainerInfo,
    val uploadMethod: UploadMethod,
) {
    override fun toString(): String =
        "ExtendedContainerInfo(containerInfo=ContainerInfo(path=" +
            "${SasRedactor.redact(containerInfo.path)}), " +
            "uploadMethod=$uploadMethod)"
}
