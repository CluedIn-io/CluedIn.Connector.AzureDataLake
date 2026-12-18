using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

using CluedIn.Core;
using CluedIn.Core.Data.Relational;
using CluedIn.Core.Streams;
using CluedIn.Core.Streams.Models;

namespace CluedIn.Connector.FileStorage.Common;

internal class StreamsHelper
{
    public static async Task ForEachStreamAsync(
        ApplicationContext applicationContext,
        IStorageConfigurationConstants configurationConstants,
        Func<ExecutionContext, ProviderDefinition, StreamModel, Task> streamTask)
    {
        var streamRepository = applicationContext.Container.Resolve<IStreamRepository>();
        var orgDataStore = applicationContext.System.Organization.DataStores.GetDataStore<OrganizationProfile>();
        var organizationProfiles = await orgDataStore.SelectAsync(applicationContext.System.CreateExecutionContext(), _ => true);
        foreach (var organizationProfile in organizationProfiles)
        {
            var executionContext = applicationContext.CreateExecutionContext(organizationProfile.Id);

            foreach (var provider in executionContext.Organization.Providers.AllProviderDefinitions.Where(x =>
                             x.ProviderId == configurationConstants.ProviderId))
            {
                var streams = await streamRepository.GetAllStreamsEx(executionContext);
                foreach (var stream in streams.Where(s => s.ConnectorProviderDefinitionId == provider.Id))
                {
                    await streamTask(executionContext, provider, stream);
                }
            }
        }
    }

    /// <summary>
    /// Gets the ids of the streams of all the organizations.
    /// </summary>
    public static async Task<HashSet<Guid>> GetAllStreamIdsAsync(ApplicationContext applicationContext)
    {
        var streamIds = new HashSet<Guid>();
        var streamRepository = applicationContext.Container.Resolve<IStreamRepository>();
        var orgDataStore = applicationContext.System.Organization.DataStores.GetDataStore<OrganizationProfile>();
        await using var systemContext = applicationContext.System.CreateExecutionContext();
        var organizationProfiles = await orgDataStore.SelectAsync(systemContext, _ => true);
        foreach (var organizationProfile in organizationProfiles)
        {
            await using var executionContext = applicationContext.CreateExecutionContext(organizationProfile.Id);
            var streams = await streamRepository.GetAllStreamsEx(executionContext);
            streamIds.UnionWith(streams.Select(stream => stream.Id));
        }

        return streamIds;
    }
}
