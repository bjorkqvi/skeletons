from geo_skeletons.managers.coordinate_manager import CoordinateManager
import xarray as xr
import numpy as np
from geo_parameters.metaparameter import MetaParameter
from geo_skeletons.errors import UnknownVariableError
import geo_parameters as gp
from typing import Union, Optional
from geo_skeletons.errors import GridError
from copy import copy
from geo_skeletons.variable_archive import (
    LIST_OF_COORD_ALIASES,
    LIST_OF_VAR_ALIASES,
    VAR_ALIASES,
    coord_alias_to_gp,
    var_alias_to_gp,
)
from geo_skeletons.dir_conversions import compute_magnitude, compute_math_direction
from .. import logger

def identify_core_in_ds(
    core: CoordinateManager,
    ds: xr.Dataset,
    aliases: dict[Union[str, MetaParameter], str] = None,
    ds_aliases: dict[str, Union[MetaParameter, str]] = None,
    ignore_vars: list[str] = None,
    only_vars: list[str] = None,
    allowed_misses: list[str] = None,
    verbose: Optional[bool] = None,
    decode_cf: bool = True,
    strict: bool = True,
    priority: str = 'components',
    proj_obj = None,
) -> tuple[dict[str, str], dict[str, str], dict[str, list[str]], list[str]]:
    """Identify the variables in the Dataset that matches the variables in the Skeleton core

    1) If 'aliases' (core-name: ds-name) mapping is given, that is used first. Key can be either a str or a MetaParameter

    2) Tries to use the standard_name set in the geo-parameters

    3) Use trivial matching (same name in skeleton and Dataset)

    Returns:

    core_coords_to_ds_coords (dict): maps the core coordinate [str] to a Dataset coordinate [str]
    core_vars_to_ds_vars (dict): maps the core variable [str] to a Dataset variable [str]
    coords_needed (list [str]): list of all coordinate names that are needed to succsessfully initialize the core

    Ex.
    Skeleton has:
     - one variables gp.wave.Hs('hs')
     - defined over 'time', 'inds', 'freq'
     - 'lon' and 'lat' specifying the 'inds'

     Dataset has:
      - one variable 'swh' with standard_name 'sea_surface_wave_significant_height'
      - defined over 'x', 'y', 'time', 'frequency'
      - 'x' defines number of points and 'y' is trivial
      - 'longitude', 'latitude' defined over 'x' and 'y'

    # Based on matching standard_name to geo-parameter
    core_vars_to_ds_vars = {'hs': 'swh'}
    # Short-long name equivalence of 'lon', 'freq' etc. hardcoded
    core_coords_to_ds_coords = {'time': 'time', 'lon': 'longitude', 'lat': 'latitude', 'freq': 'frequency'}
    coords_needed = {'lon','lat','time','freq'}

    Now skeleton can be initialized and data 'hs' set:
    skeleton = SkeletonClass(**core_cords)
    for var, ds_var in core_vars_to_ds_vars.items():
        skeleton.set(var, ds.get(ds_var), coords=coord_map[var])"""

    # Start by remapping any possible MetaParameters to a string
    allowed_misses = allowed_misses or []
    aliases = _remap_core_aliases_keys_to_strings(aliases, core, ds)

    aliases = aliases or {}
    ds_aliases = ds_aliases or {}
    ignore_vars = ignore_vars or []
    only_vars = only_vars or []
    core_vars_to_ds_vars = {}
    core_coords_to_ds_coords = {}
    coords = core.coords("init")

    for key in list(ds_aliases.keys()):
        if not key in list(ds.data_vars) + list(ds.coords):
            del ds_aliases[key]
    for coord in coords:
        search_param = core.meta_parameter(coord) or coord
        ds_coord = _map_geo_parameter_to_ds_variable(
            search_param,
            ds,
            aliases=aliases,
            ds_aliases=ds_aliases,
            ignore_vars=ignore_vars,
            only_vars=only_vars,
            ignore_dir_ambiguity=False,
            verbose=verbose,
        )

        if ds_coord is not None:
            core_coords_to_ds_coords[coord] = ds_coord

    for var in core.data_vars('noncoordinate') + core.masks():
        search_param = core.meta_parameter(var) or var
        # Find the parameter straight up
        ds_var_x = _map_geo_parameter_to_ds_variable(
            search_param,
            ds,
            aliases=aliases,
            ds_aliases=ds_aliases,
            ignore_vars=ignore_vars,
            only_vars=only_vars,
            ignore_dir_ambiguity=False,
            verbose=verbose,
        )

        if ds_var_x is not None:
            core_vars_to_ds_vars[var] = ds_var_x
            continue

        if not decode_cf:
            continue


        # Find e.g. fp when we want Tp, or WindDirTo when we want WindDir
        ds_var_x, transform_function, dir_type, projected = (
            _map_similar_geo_parameter_to_ds_variable(
                search_param,
                ds,
                aliases=aliases,
                ds_aliases=ds_aliases,
                ignore_vars=ignore_vars,
                only_vars=only_vars,
                verbose=verbose,
            )
        )
        if ds_var_x is not None:
            core_vars_to_ds_vars[var] = (
                ds_var_x,
                None,
                transform_function,
                dir_type,
                projected,
            )
            continue

        # Find e.g. x_wind and y_wind when we want Wind or WindDir
        ds_var_x, ds_var_y, transform_function, dir_type, projected = (
            _map_geo_parameter_to_components_in_ds(
                search_param,
                ds,
                aliases=aliases,
                ds_aliases=ds_aliases,
                ignore_vars=ignore_vars,
                only_vars=only_vars,
                verbose=verbose,
            )
        )
        if ds_var_x is not None:
            core_vars_to_ds_vars[var] = (
                ds_var_x,
                ds_var_y,
                transform_function,
                dir_type,
                projected,
            )

    for var in core.magnitudes() + core.directions():
        search_param = core.meta_parameter(var) or var

        ds_var = _map_geo_parameter_to_ds_variable(
            search_param,
            ds,
            aliases=aliases,
            ds_aliases=ds_aliases,
            ignore_vars=ignore_vars,
            only_vars=only_vars,
            ignore_dir_ambiguity=False,
            verbose=verbose,
        )

        if ds_var is not None:
            core_vars_to_ds_vars[var] = ds_var
            continue

        ds_var_x, transform_function, dir_type, projected = (
            _map_similar_geo_parameter_to_ds_variable(
                search_param,
                ds,
                aliases=aliases,
                ds_aliases=ds_aliases,
                ignore_vars=ignore_vars,
                only_vars=only_vars,
                verbose=verbose,
            )
        )
        if ds_var_x is not None:
            core_vars_to_ds_vars[var] = (
                ds_var_x,
                None,
                transform_function,
                dir_type,
                projected,
            )
    
    xy_set = (
        core_coords_to_ds_coords.get("x") is not None
        and core_coords_to_ds_coords.get("y") is not None
    )
    lonlat_set = (
        core_coords_to_ds_coords.get("lon") is not None
        and core_coords_to_ds_coords.get("lat") is not None
    )

    grid_miss_allowed = ("x" in allowed_misses and "y" in allowed_misses) or (
        "lon" in allowed_misses and "lat" in allowed_misses
    )

    if not lonlat_set and not xy_set:
        if strict and not grid_miss_allowed:
            raise GridError("Can't find x/y lon/lat pair in Dataset!")
        # Remove the unused pari x/y or lon/lat
        # Both lon/lat and x/y can be present. Then use lon/lat, since x/y can just be a bad version of x=inds and y=trivial
        coords_needed = core.coords("init")
    else:
        if lonlat_set and xy_set:
            if proj_obj is None:
                logger.log.info(f"Both 'lon'/'lat' and 'x'/'y' set, and no projection found. Prioritizing 'lon'/'lat'...")
                coords_needed = core.coords("init", cartesian=False)
            else:
                logger.log.info(f"Both 'lon'/'lat' and 'x'/'y' set, and projection found. Prioritizing 'x'/'y'...")
                coords_needed = core.coords("init", cartesian=True)
        coords_needed = core.coords("init", cartesian=(not lonlat_set))

    core_vars_to_ds_vars = prioritize_components_or_magdir(core, core_vars_to_ds_vars, priority, verbose)

    return (
        core_coords_to_ds_coords,
        core_vars_to_ds_vars,
        coords_needed,
    )

def prioritize_components_or_magdir(core: CoordinateManager, core_vars_to_ds_vars: dict[str, str], priority: str, verbose: bool) -> dict[str,str]:
    """Decided if data should be set using components or magnitude and direction in case both are present in the xarray dataset."""
    clean_core_vars_to_ds_vars = copy(core_vars_to_ds_vars)
    if priority == 'components':
        for key in core_vars_to_ds_vars.keys():
            is_magdir = key in core.magnitudes() or key in core.directions()
            if is_magdir:
                has_components = core_vars_to_ds_vars.get(core.get(key).x) is not None and core_vars_to_ds_vars.get(core.get(key).y) is not None
            else:
                continue
            if has_components:
                if verbose:
                    logger.log.info(f"Will not set '{key}' because priority is 'components'.")
                del clean_core_vars_to_ds_vars[key]
    elif priority == 'magdir':
        for key in core_vars_to_ds_vars.keys():
            is_component = core.is_component(key)
            if is_component:
                has_magdir = core_vars_to_ds_vars.get(core.get(key).magnitude) is not None and core_vars_to_ds_vars.get(core.get(key).direction) is not None
            else:
                continue
            if has_magdir:
                if verbose:
                    logger.log.info(f"Will not set '{key}' because priority is 'magdir'.")
                del clean_core_vars_to_ds_vars[key]
    else:
        raise KeyError(f"'priority' must be either 'components' or 'magdir', not '{priority}'!")

    return clean_core_vars_to_ds_vars


def gather_coord_values(
    coords_needed: list[str],
    ds: xr.Dataset,
    core_coords_to_ds_coords: dict[str, str],
    extra_coords: dict[str, Union[np.ndarray, xr.DataArray]],
) -> dict[str, np.ndarray]:
    """Gathers the coordinate values from the xarray Dataset and appends in any missing values that are provided in the extra_coords dict

    If lon/lat or x/y has a time dimension, that is removed with nanmedian"""
    coords = {}

    for coord in coords_needed:
        val = (
            extra_coords.get(coord)
            if extra_coords.get(coord) is not None
            else ds.get(core_coords_to_ds_coords.get(coord))
        )

        if isinstance(val, xr.DataArray):
            if coord in ["x", "y", "lon", "lat"] and "time" in val.dims:
                val = val.median(dim="time", skipna=True)
            val = val.data

        coords[coord] = val

    return coords


def _map_geo_parameter_to_ds_variable(
    param: Union[MetaParameter, str],
    ds: xr.Dataset,
    aliases: dict[str, str],
    ds_aliases: dict[str, Union[MetaParameter, str]],
    ignore_vars: list[str],
    only_vars: list[str],
    ignore_dir_ambiguity: bool,
    verbose: bool,
) -> Union[str, None]:
    """Gets a given coordinate from a Dataset:

    1) If a explicit alias mapping is given, return that.
    2) Try using standard_name matching from possible geo-parameter in the core (if decode_cf = True [Default])
    3) Try to match 'var' exactly to something in the Dataset
    4) Try to match known aliases of 'var' to something in the Dataset
    5) Return None if not found

    E.g. var = 'lon'
    1) See if e.g. aliases['lon'] = 'some_other_name_in_ds' is defined
    2) Get the geo-parameter gp.grid.Lon from the core and match the standard name 'longitude' to standard names in the Dataset
    3) Try to find 'lon' directly in eiher ds.data_vars or ds.coords
    4) Go through known aliases of 'lon' (e.g. 'longitude') and try to find the alias 'longitude' in eiher ds.data_vars or ds.coords
    """
    var_str, param = gp.decode(param, init=True)
    # 1) Use aliases mapping if exists
    if aliases.get(var_str) is not None:
        return_var = aliases.get(var_str)
        if logger.is_verbose(verbose):
            logger.log.info("Alias: {var_str} >> {return_var}")
        return return_var

    if param is None:
        param = coord_alias_to_gp(var_str) or var_alias_to_gp(var_str)
        if not gp.is_gp(param):
            param = None
        else:
            if logger.is_verbose(verbose):
                logger.log.info(f"Internal alias map: {var_str} >> {param}")

    ## Find in ds_aliases
    # Only use var_str if we have no param OR param has now dir_type and we are not set to ignore that
    # E.g. 'dirp' and gp.wave.Dirp will not match only using a string 'dirp' because of directional ambiguity
    # Unless we set ignore_dir_ambiguity, which is needed if we read e.g. inverse parameters
    if ignore_dir_ambiguity:
        directional_ambiguity = False
    elif param is None:
        directional_ambiguity = True
    elif param.dir_type() is None:
        directional_ambiguity = False
    else:
        directional_ambiguity = True

    ds_match = _match_ds_aliases_to_parameter(var_str, ds_aliases, directional_ambiguity)
    if ds_match is not None:
        if logger.is_verbose(verbose):
            logger.log.info(f"Dataset Alias: {var_str} >> {ds_match}")
        return ds_match

    if param is not None:
        ds_match = _match_ds_aliases_to_parameter(param, ds_aliases, directional_ambiguity)
        if ds_match is not None:
            if logger.is_verbose(verbose):
                logger.log.info(f"Dataset Alias: {param} >> {ds_match}")
            return ds_match

    if param is not None:
        ds_var = _find_geoparameter_in_ds(
            param,
            ds,
            ignore_vars=ignore_vars + list(ds_aliases.keys()),
            only_vars=only_vars,
        )

        if ds_var is not None:
            if len(ds_var) == 1:
                if logger.is_verbose(verbose):
                    logger.log.info(f"Match: {param} >> {ds_var}")
                var_shape = ds.get(ds_var[0]).squeeze().shape

                if var_str not in ['lon','lat','time','x','y'] or len(var_shape) < 2:
                    return ds_var[0]
                else:
                    if logger.is_verbose(verbose):
                        logger.log.info(f"Expected '{var_str}' to be an array but '{ds_var[0]}' has shape {var_shape}. Skipping.")
                    return None
            elif len(ds_var) > 1:
                if logger.is_verbose(verbose):
                    logger.log.info(
                        f"Conflicting matches in Dataset for {param} [{var_str}]: {ds_var}!"
                    )
                return None

        if param.is_in(VAR_ALIASES.keys()):
            ds_coords = {c.lower(): c for c in ds.coords}
            ds_vars = {dv.lower(): dv for dv in ds.data_vars}
            alias_list = VAR_ALIASES.get(param.find_me_in(VAR_ALIASES.keys())[0])
            for alias_var in alias_list:  # E.g. LON_ALIASES = ['lon','lognitude']
                # E.g. 'longitude' in ds.data_vars
                if alias_var in ds_coords.keys():
                    if logger.is_verbose(verbose):
                        logger.log.info(f"Intenal alias map: {param} >> {alias_var}")
                    return ds_coords[alias_var]
                if alias_var in ds_vars.keys():
                    if logger.is_verbose(verbose):
                        logger.log.info(f"Intenal alias map: {param} >> {alias_var}")
                    return ds_vars[alias_var]

    # 3) Try to see it the name is the same in the skeleton and the dataset
    # Don't do this name matching for directional variables because of the from-to ambiguity
    ds_coords = {c.lower(): c for c in ds.coords}
    ds_vars = {dv.lower(): dv for dv in ds.data_vars}

    if param is None or param.dir_type() is None:
        if var_str.lower() in ds_vars:
            if logger.is_verbose(verbose):
                logger.log.info(f"Exact name match: {var_str} >> {var_str}")
            return var_str

    if var_str.lower() in ds_coords:
        if logger.is_verbose(verbose):
            logger.log.info(f"Exact name match: {var_str} >> {var_str}")
        return var_str

    # 4) Reads from a known list of aliases
    for alias_list in LIST_OF_COORD_ALIASES + LIST_OF_VAR_ALIASES:
        if var_str.lower() in alias_list:  # E.g. 'lon' in LON_ALIASES
            for alias_var in alias_list:  # E.g. LON_ALIASES = ['lon','lognitude']
                # E.g. 'longitude' in ds.data_vars
                if alias_var in ds_coords.keys():
                    if logger.is_verbose(verbose):
                        logger.log.info(f"Intenal str-alias map: {var_str} >> {alias_var}")
                    return ds_coords[alias_var]
                if alias_var in ds_vars.keys():
                    if logger.is_verbose(verbose):
                        logger.log.info(f"Intenal str-alias map: {var_str} >> {alias_var}")
                    return ds_vars[alias_var]

                ds_match = _match_ds_aliases_to_parameter(alias_var, ds_aliases, directional_ambiguity=False)
                if ds_match in ds.coords or ds_match in ds.data_vars:
                    if logger.is_verbose(verbose):
                        logger.log.info(
                            f"Intenal str-alias and Dataset aliases: {var_str} >> {ds_match}"
                        )
                    return ds_match

    return None


def _match_ds_aliases_to_parameter(
    var: Union[MetaParameter, str], ds_aliases: dict[str, Union[MetaParameter, str]], directional_ambiguity: bool
) -> Union[str, None]:
    """Goes through ds_aliases and see if there is defined ds-parameter that matches the give parameter

    E.g. Core has parameter gp.wave.Hs('swh')

    ds_aliases = {'Hm0': gp.wave.Hs} -> Match and return 'Hm0' bases on gp.wave.Hs('swh').is_same(gp.wave.Hs)
    ds_aliases = {'Hm0': 'swh'} -> Match and return 'Hm0' bases on gp.wave.Hs('swh').name == 'swh'
    ds_aliases = {'Hm0': 'hs'} -> No match, return None
    """

    matching_ds_keys = []
    var_str, param = gp.decode(var)
    for key, value in ds_aliases.items():
        ds_var_str, ds_meta = gp.decode(value)
        
        
        
        if param is not None and ds_meta is not None:
            if ds_meta.is_same(param):
                matching_ds_keys.append(key)
        elif ds_var_str == var_str and not directional_ambiguity:
            matching_ds_keys.append(key)
            
    if len(matching_ds_keys) == 1:
        return matching_ds_keys[0]
    else:
        return None


def _find_geoparameter_in_ds(
    param: MetaParameter, ds: xr.Dataset, ignore_vars: list[str], only_vars: list[str]
) -> Union[str, None]:
    """Finds a geo-parameter from a Dataset and returns the variable name if a unique match is made"""
    if param is None:
        return None

    ds_var = param.find_me_in_ds(ds)

    ds_var = set(ds_var) - set(ignore_vars)
    if only_vars:
        ds_var = ds_var.intersection(set(only_vars))
    ds_var = list(ds_var)

    if not ds_var:
        return None

    if len(ds_var) == 1:
        return ds_var

    ds_var_name_match = [
        dv for dv in ds_var if param.name == dv
    ]  # See if we have a perfect name match

    if len(ds_var_name_match) == 1:
        return ds_var_name_match

    if len(ds_var) > 1:
        return ds_var
    # if ds_var:
    #     raise ValueError(
    #         f"The variable '{param.name}' matches {ds_var} in the Dataset. Specify which one to read by e.g. aliases = {{'{param.name}': '{ds_var[0]}'}}"
    #     )

    return None


def _map_similar_geo_parameter_to_ds_variable(
    var: Union[MetaParameter, str],
    ds: xr.Dataset,
    aliases: dict[str, str],
    ds_aliases: dict[str, Union[MetaParameter, str]],
    ignore_vars: list[str],
    only_vars: list[str],
    verbose: bool,
):
    """Get similar geo-parameter from Dataset (e.g. get fp if we want Tp)"""
    if not gp.is_gp(var):
        var = var_alias_to_gp(var) or coord_alias_to_gp(var)
    if var is None:
        return None, None, None, None

    if var.i_am() == "period":
        ds_var = _map_geo_parameter_to_ds_variable(
            var.my_family("frequency"),
            ds,
            aliases=aliases,
            ds_aliases=ds_aliases,
            ignore_vars=ignore_vars,
            only_vars=only_vars,
            ignore_dir_ambiguity=False,
            verbose=verbose,
        )
        transform_function = lambda x, y: 1 / x
        dir_type = None
        projected = None
    elif var.i_am() == "frequency":
        ds_var = _map_geo_parameter_to_ds_variable(
            var.my_family("period"),
            ds,
            aliases=aliases,
            ds_aliases=ds_aliases,
            ignore_vars=ignore_vars,
            only_vars=only_vars,
            ignore_dir_ambiguity=False,
            verbose=verbose,
        )
        transform_function = lambda x, y: 1 / x
        dir_type = None
        projected = None
    elif var.i_am() == "direction":
        ds_var = _map_geo_parameter_to_ds_variable(
            var.my_family("opposite_direction"),
            ds,
            aliases=aliases,
            ds_aliases=ds_aliases,
            ignore_vars=ignore_vars,
            only_vars=only_vars,
            ignore_dir_ambiguity=True,
            verbose=verbose,
        )
        transform_function = lambda x, y: x # dir_type takes care of the conversion, so lambda can be trivial
        dir_type = var.my_family("opposite_direction").dir_type()
        projected = None
    elif var.i_am() == "opposite_direction":
        ds_var = _map_geo_parameter_to_ds_variable(
            var.my_family("direction"),
            ds,
            aliases=aliases,
            ds_aliases=ds_aliases,
            ignore_vars=ignore_vars,
            only_vars=only_vars,
            ignore_dir_ambiguity=True,
            verbose=verbose,
        )
        transform_function = lambda x, y: x # dir_type takes care of the conversion, so lambda can be trivial
        dir_type = var.my_family("direction").dir_type()
        projected = None
    elif var.i_am() == "x":
        ds_var = _map_geo_parameter_to_ds_variable(
            var.my_family("east"),
            ds,
            aliases=aliases,
            ds_aliases=ds_aliases,
            ignore_vars=ignore_vars,
            only_vars=only_vars,
            ignore_dir_ambiguity=False,
            verbose=verbose,
        )
        transform_function = lambda x, y: x
        dir_type = None
        projected = False
    elif var.i_am() == "y":
        ds_var = _map_geo_parameter_to_ds_variable(
            var.my_family("north"),
            ds,
            aliases=aliases,
            ds_aliases=ds_aliases,
            ignore_vars=ignore_vars,
            only_vars=only_vars,
            ignore_dir_ambiguity=False,
            verbose=verbose,
        )
        transform_function = lambda x, y: x
        dir_type = None
        projected = False
    elif var.i_am() == "east":
        ds_var = _map_geo_parameter_to_ds_variable(
            var.my_family("x"),
            ds,
            aliases=aliases,
            ds_aliases=ds_aliases,
            ignore_vars=ignore_vars,
            only_vars=only_vars,
            ignore_dir_ambiguity=False,
            verbose=verbose,
        )
        transform_function = lambda x, y: x
        dir_type = None
        projected = True
    elif var.i_am() == "north":
        ds_var = _map_geo_parameter_to_ds_variable(
            var.my_family("y"),
            ds,
            aliases=aliases,
            ds_aliases=ds_aliases,
            ignore_vars=ignore_vars,
            only_vars=only_vars,
            ignore_dir_ambiguity=False,
            verbose=verbose,
        )
        transform_function = lambda x, y: x
        dir_type = None
        projected = True
    else:
        return None, None, None, None

    if ds_var is not None:
        if logger.is_verbose(verbose):
            logger.log.info(f"Mapping {var} >> {ds_var} using {transform_function} assuming dir_type {dir_type} and projected={projected}")
        return ds_var, transform_function, dir_type, projected

    return None, None, None, None


def _map_geo_parameter_to_components_in_ds(
    var: Union[MetaParameter, str],
    ds: xr.Dataset,
    aliases: dict[str, str],
    ds_aliases: dict[str, Union[MetaParameter, str]],
    ignore_vars: list[str],
    only_vars: list[str],
    verbose: bool,
):
    """Get components from Dataset (e.g. get x_wind, y_wind if we want wind_speed)"""
    if not gp.is_gp(var):
        var = var_alias_to_gp(var) or coord_alias_to_gp(var)
    if var is None:
        return None, None, None, None, None

    if var.i_am() in ["magnitude", "direction", "opposite_direction"]:
        if var.my_family("x") is not None and var.my_family("y") is not None:
            ds_var_x = _map_geo_parameter_to_ds_variable(
                var.my_family("x"),
                ds,
                aliases=aliases,
                ds_aliases=ds_aliases,
                ignore_vars=ignore_vars,
                only_vars=only_vars,
                ignore_dir_ambiguity=False,
                verbose=verbose,
            )
            ds_var_y = _map_geo_parameter_to_ds_variable(
                var.my_family("y"),
                ds,
                aliases=aliases,
                ds_aliases=ds_aliases,
                ignore_vars=ignore_vars,
                only_vars=only_vars,
                ignore_dir_ambiguity=False,
                verbose=verbose,
            )
            projected = True
        elif var.my_family("east") is not None and var.my_family("north") is not None:
            ds_var_x = _map_geo_parameter_to_ds_variable(
                var.my_family("east"),
                ds,
                aliases=aliases,
                ds_aliases=ds_aliases,
                ignore_vars=ignore_vars,
                only_vars=only_vars,
                ignore_dir_ambiguity=False,
                verbose=verbose,
            )
            ds_var_y = _map_geo_parameter_to_ds_variable(
                var.my_family("north"),
                ds,
                aliases=aliases,
                ds_aliases=ds_aliases,
                ignore_vars=ignore_vars,
                only_vars=only_vars,
                ignore_dir_ambiguity=False,
                verbose=verbose,
            )
            projected = False

        else:
             return None, None, None, None, None
    else:
        return None, None, None, None, None

    if var.i_am() == "magnitude":
        transform_function = compute_magnitude
        dir_type = None
    elif var.i_am() in ["direction", "opposite_direction"]:
        transform_function = compute_math_direction
        dir_type = "math"
    if ds_var_x is not None and ds_var_y is not None:
        if logger.is_verbose(verbose):
            logger.log.info(f"Mapping {var} >> {ds_var_x}, {ds_var_y} using {transform_function} assuming dir_type {dir_type} and projected={projected}")
        return ds_var_x, ds_var_y, transform_function, dir_type, projected

    return None, None, None, None, None


def _remap_core_aliases_keys_to_strings(
    aliases: dict[Union[str, MetaParameter], str],
    core: CoordinateManager,
    ds: xr.Dataset,
) -> dict[str, str]:
    """core_aliases migh be given as e.g. {gp.wave.Hs: 'hsig'}
    If the name in the core for gp.wave.Hs is 'hs', then we remap to {'hs': 'hsig'}
    """
    aliases_str = {}
    if aliases is not None:
        for core_var, ds_var in aliases.items():
            name, param = gp.decode(core_var)
            if param is not None:
                name = core.find_cf(param.standard_name())
                if (
                    name is not None and len(name) == 1
                ):  # Found exactly one matching name
                    if ds_var in ds.data_vars:  # Only add it if it actually exists
                        aliases_str[name[0]] = ds_var
            else:
                if ds_var in ds.data_vars:  # Only add it if it actually exists
                    aliases_str[name] = ds_var
    return aliases_str


# def find_closeset_relative_in_core(meta: MetaParameter, core, allowed_vars: list[str]=None):
#     """Finds the closest relative of a MetaParameter in the core
    
#     1) If as is, then return that, e.g. gp.wind.WindDir -> gp.wind.WindDir
#     2) If opposite_direction available, return that, e.g. gp.wind.WindDir -> gp.wind.WindDirTo
#     3) If period inverse available, return that e.g. gp.wave.Tp -> gp.wave.Fp
#     4) If projected verson of component is available, return that, e.g. gp.wind.XWind -> gp.wind.EastWind"""
#     name = find_parameter_straight_up(core, meta, allowed_vars)
#     if name is not None:
#         return name

    
def _clean_names(names: list[str], key: MetaParameter):
    """Try to get a name match if we have several variables defined over a the same MetaParameter
    E.g. gp.wave.Hs('buoy') and gp.wave.Hs('model') both match gp.wave.Hs, but if gp.wave.Hs('buoy') is given, be can match it."""
    if not names:
        return None
    if len[names] > 2:
        if gp.is_class(key):
            raise UnknownVariableError(f"Class {key} match variables: {name}. Cannot make an unambiguous match.")
        
        clean_names = [name for name in name]
    
    if len(names) == 1:
        return name[0]


def find_parameter_straight_up(core, key: MetaParameter, allowed_vars: list[str]) -> str:
    """Finds a geo-parameter in the core, unless it has been set befor"""
    name = core.find(key)
    
    if len(name) > 1:
        raise UnknownVariableError(f"MetaParameter {key} match variables: {name}. Cannot make an unambiguous match.")

    name = name[0] if name else None
    
    if name in allowed_vars:
        return name

def find_opposite_direction(core, key: MetaParameter, allowed_vars: list[str]) -> str:
    """Finds a directional parameter in the core, or possibly its version with an opposite direction (e.g. WindDirTo insteal of WindDir)"""
    if key.dir_type() is None:
        return None
    
    name = core.find(key.opposite_direction())
    if len(name) > 1:
        raise UnknownVariableError(f"MetaParameter {key} match variables: {name}. Cannot make an unambiguous match.")
    name = name[0] if name else None

    if name in allowed_vars:
        return name
    

def find_period_inverse(core, key: MetaParameter, allowed_vars: list[str]) -> str:
    """Finds period inverse of parameter in core, e.g. find Tp when Fp is given"""
    if key.i_am() not in ['period', 'frequency', 'angular_frequency']:
        return None

    vars = ['period', 'frequency', 'angular_frequency']
    vars.remove(key.i_am())

    for var in vars:
        name = core.find(key.my_family().get(var))
        if len(name) > 1:
            raise UnknownVariableError(f"MetaParameter {key} match variables: {name}. Cannot make an unambiguous match.")
        name = name[0] if name else None
        if name in allowed_vars:
            return name

def find_rotated_component(core, key: MetaParameter, allowed_vars: list[str]) -> str:
    """Finds the rotated version of the parameter, e.g. EastWind instead of XWind.""" 
    if key.my_twin() is None:
        return None
    name = core.find(key.rot())
    if len(name) > 1:
        raise UnknownVariableError(f"MetaParameter {key} match variables: {name}. Cannot make an unambiguous match.")
    name = name[0] if name else None
    if name in allowed_vars:
        return name