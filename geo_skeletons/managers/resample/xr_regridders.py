from ... import logger 

def xr_regrid_gridded_to_gridded(data, new_grid, new_data, verbose, method: str='nearest', drop_nan: bool=False, mask_nan: float=None,**kwargs):
    """Regrids gridded data using RegularGridInterpolator, which is faster than griddata"""
    
    if not data.is_gridded():
        raise Exception('Input data needs to be gridded!')

    if not new_data.is_gridded():
        raise Exception('Requested grid needs to be gridded!')
    
    if logger.is_verbose(verbose):
        logger.log.info(f"Using method '{method}'")
    
    if drop_nan:
        pass
        #if logger.is_verbose(verbose):
        #    logger.log.info(f'Cannot drop nans and keep data gridded. Redirecting interpolation to {xr_regrid_point_data}')
        #new_data = xr_regrid_point_data(data, new_grid, new_data, verbose, method=method, drop_nan=drop_nan, mask_nan=mask_nan,**kwargs)
        #return new_data

    if data.core.is_projected():
        x_target = new_data.xgrid(crs=data.proj.crs())
        y_target = new_data.ygrid(crs=data.proj.crs())
    else:
        lon_target = new_data.longrid()
        lat_target = new_data.latgrid()
    
    for var_name in data.core.data_vars('all'):
        da = data.get(var_name, strict=True, data_array=True)
        if da is not None:
            
            query = {data.core.x_str: (("y", "x"), x_target), data.core.y_str:(("y", "x"), y_target)}
            
            da_i = da.interp(**query, method=method)
            new_data.set(var_name, da_i.data)
    return new_data
xr_regridders = {'gridded_to_gridded': xr_regrid_gridded_to_gridded,'available': True, 'installation': 'Native (default)', 'options': 'drop_nan: bool, mask_nan: float'}